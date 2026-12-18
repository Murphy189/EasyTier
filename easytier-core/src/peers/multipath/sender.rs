//! The send side of one destination: its paths, what each path is measured
//! to carry, and which path each packet takes.
//!
//! Every path has its own rate controller, fed by the receiver's per-path
//! reports, the same controller that paces a single UDP connection. The
//! scheduler keeps a virtual queue per path that drains at the path's rate.
//!
//! * Packet level: each packet goes to the path where it would arrive first,
//!   counting the path's queue, its rate and half its round-trip time. A
//!   faster path takes packets until its queue makes a slower path arrive
//!   earlier, so the paths fill in proportion to their rates and the delay
//!   difference stays small. The receiver restores the order.
//! * Flow level: a new flow goes to the path whose recent load is lowest
//!   relative to its rate, the shorter round trip breaking ties, and stays
//!   there while it keeps sending. Packets of a flow are never reordered, so
//!   one flow is limited to one path. A flow that paused for longer than
//!   the slowest path's round trip has nothing left in flight, so it is
//!   placed again, on the path where its packet would arrive first: light
//!   flows, such as interactive traffic, so move back to the fastest path
//!   as soon as a transfer that pushed them off it ended.
//!
//! A path that has not been measured yet, or not recently, gets a probe
//! now and then: a small packet of its own, which the receiver counts and
//! drops, so its round-trip time is known when the other paths fill up.
//! A path that was sent packets and has not answered for a second more
//! than its round trip takes no data until it answers again, so a path
//! that never worked, or stopped working, loses little data while its
//! probes find out whether it came back.

use std::collections::HashMap;

use crate::{
    foundation::time::{Duration, Instant},
    packet::FlowHash,
    peers::conn::{
        fec::pacing::{MIN_RATE, RateController, SendHistory},
        peer_conn::PeerConnId,
    },
};

use super::wire::{FLAG_ORDERED, FLAG_PROBE, PathFeedback, Trailer};
use crate::config::PeerId;

/// The rate assumed for a path that has not been measured, in bytes per
/// second (8 Mbit/s). It only decides where packets go until the first
/// reports arrive.
pub(crate) const DEFAULT_RATE: f64 = 1_000_000.0;
/// The round-trip time assumed for a path with no measurement or hint.
const DEFAULT_RTT: Duration = Duration::from_millis(100);
/// A virtual queue longer than this is cut, so a burst does not commit a
/// path to packets far into the future.
const MAX_BACKLOG: Duration = Duration::from_millis(200);
/// A path that took no packet for this long gets a probe.
const PROBE_INTERVAL: Duration = Duration::from_millis(500);
/// The size a probe counts as against a path's queue and load.
const PROBE_LEN: usize = 64;
/// A path that was sent packets but reported nothing for this long is
/// considered broken; it only gets probes until reports resume.
const DEAD_AFTER: Duration = Duration::from_secs(3);
/// A path that has not answered for this long beyond its round trip takes
/// no data until it answers. Receivers report every few hundred
/// milliseconds while packets arrive.
const SUSPECT_AFTER: Duration = Duration::from_secs(1);
/// A measured rate stays usable for weighting this long after the reports
/// that measured it stopped.
const BANDWIDTH_MEMORY: Duration = Duration::from_secs(30);
/// How long a path's lowest round trip is kept. The rate controller forgets
/// its own sooner, so a transfer longer than that leaves it at the queued
/// round trip; placing flows needs what the path gives once that queue is
/// gone.
const FLOOR_RTT_MEMORY: Duration = Duration::from_secs(60);
/// Flow bindings: buckets, and how long an idle binding is kept.
const FLOW_BUCKETS: u64 = 4096;
const FLOW_IDLE: Duration = Duration::from_secs(120);
/// Added to the round trip of a flow's path before the paused flow is
/// placed again.
const FLOW_SETTLE_MARGIN: Duration = Duration::from_millis(20);
/// A flow paused this long is placed again whatever its path's round trip
/// says: a smoothed round trip lags behind a queue that drained, and a
/// packet reordered after such a pause costs nothing.
const FLOW_SETTLE_MAX: Duration = Duration::from_millis(500);
/// How fast the per-path load average follows the bytes sent.
const LOAD_HALF_LIFE: Duration = Duration::from_millis(500);
/// Paths kept per destination.
pub(crate) const MAX_PATHS: usize = 8;

/// How a path reaches the destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PathKey {
    /// One of the destination's own connections.
    Conn(PeerConnId),
    /// Through a directly connected peer that forwards to the destination.
    Gateway(PeerId),
    /// Through a public server this node joined as a foreign client, which
    /// forwards to the destination.
    Foreign(PeerId),
}

impl PathKey {
    pub fn is_relay(&self) -> bool {
        !matches!(self, PathKey::Conn(_))
    }
}

/// A path found by discovery, with the round-trip time known for it so far.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PathInfo {
    pub key: PathKey,
    pub rtt_hint: Option<Duration>,
    pub label: String,
}

/// The decision for one packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Assignment {
    pub key: PathKey,
    pub trailer: Trailer,
}

struct SendPath {
    id: u8,
    info: PathInfo,
    next_seq: u64,
    history: SendHistory,
    controller: RateController,
    last_bandwidth: Option<(f64, Instant)>,
    /// The lowest round trip lately, and when it was measured.
    floor_rtt: Option<(Duration, Instant)>,
    /// When the path's virtual queue is empty.
    next_free: Instant,
    last_sent: Option<Instant>,
    last_feedback: Option<Instant>,
    /// The first packet sent since the last report.
    unanswered_since: Option<Instant>,
    /// Bytes per second recently assigned to the path.
    load: f64,
    load_at: Instant,
    sent_packets: u64,
    sent_bytes: u64,
    probes: u64,
    /// Packets other than probes were sent since the last report.
    loaded: bool,
}

impl SendPath {
    fn new(id: u8, info: PathInfo, now: Instant) -> Self {
        Self {
            id,
            info,
            next_seq: 0,
            history: SendHistory::default(),
            controller: RateController::default(),
            last_bandwidth: None,
            floor_rtt: None,
            next_free: now,
            last_sent: None,
            last_feedback: None,
            unanswered_since: None,
            load: 0.0,
            load_at: now,
            sent_packets: 0,
            sent_bytes: 0,
            probes: 0,
            loaded: false,
        }
    }

    /// Packets went out and no report followed in the time one should
    /// have: the path may not deliver.
    fn suspect(&self, now: Instant) -> bool {
        self.unanswered_since
            .is_some_and(|since| now.saturating_duration_since(since) > SUSPECT_AFTER + self.rtt())
    }

    fn dead(&self, now: Instant) -> bool {
        self.unanswered_since
            .is_some_and(|since| now.saturating_duration_since(since) > DEAD_AFTER)
    }

    fn bandwidth(&self, now: Instant) -> Option<f64> {
        self.controller.bandwidth().or_else(|| {
            self.last_bandwidth
                .filter(|(_, at)| now.saturating_duration_since(*at) < BANDWIDTH_MEMORY)
                .map(|(rate, _)| rate)
        })
    }

    /// The rate to fill the virtual queue at, in bytes per second: the
    /// controller's rate while it probes above the estimate, never less
    /// than the estimate. Draining below it, as a single connection does
    /// after a probe, would only push packets to slower paths here.
    fn rate(&mut self, now: Instant) -> f64 {
        let bandwidth = self.bandwidth(now);
        self.controller
            .pacing_rate(now)
            .into_iter()
            .chain(bandwidth)
            .max_by(f64::total_cmp)
            .unwrap_or(DEFAULT_RATE)
            .max(MIN_RATE)
    }

    fn measured(&mut self, now: Instant) -> bool {
        self.controller.pacing_rate(now).is_some()
    }

    /// The round trip without queueing: the lowest measured lately, or the
    /// hint, or the smoothed one.
    fn base_rtt(&self) -> Duration {
        self.floor_rtt
            .map(|(floor, _)| floor)
            .or(self.info.rtt_hint)
            .unwrap_or_else(|| self.rtt())
    }

    fn note_floor_rtt(&mut self, now: Instant) {
        let Some(min) = self.controller.min_rtt() else {
            return;
        };
        if self.floor_rtt.is_none_or(|(floor, at)| {
            min <= floor || now.saturating_duration_since(at) > FLOOR_RTT_MEMORY
        }) {
            self.floor_rtt = Some((min, now));
        }
    }

    fn rtt(&self) -> Duration {
        self.controller
            .rtt()
            .or(self.info.rtt_hint)
            .unwrap_or(DEFAULT_RTT)
    }

    fn decayed_load(&self, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(self.load_at).as_secs_f64();
        self.load * 0.5f64.powf(elapsed / LOAD_HALF_LIFE.as_secs_f64())
    }

    fn record(&mut self, len: usize, probe: bool, now: Instant) -> u32 {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.history.record(seq, now);
        self.last_sent = Some(now);
        self.unanswered_since.get_or_insert(now);
        if !probe {
            // Probes go on every path; counted, they would decide between
            // idle paths instead of the paths' delays.
            self.load = self.decayed_load(now)
                + len as f64 / LOAD_HALF_LIFE.as_secs_f64() * std::f64::consts::LN_2;
            self.load_at = now;
        }
        self.sent_packets += 1;
        self.sent_bytes += len as u64;
        seq as u32
    }
}

/// What the scheduler knows about one path, for statistics.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PathStats {
    pub id: u8,
    pub label: String,
    pub relay: bool,
    pub bandwidth_bps: u64,
    pub rtt_us: u64,
    pub sent_packets: u64,
    pub sent_bytes: u64,
    pub probes: u64,
    pub alive: bool,
}

/// The send state of one destination.
pub(crate) struct Destination {
    paths: Vec<SendPath>,
    next_path_id: u8,
    stream_seq: u64,
    flows: HashMap<u64, (u8, Instant)>,
}

impl Default for Destination {
    fn default() -> Self {
        Self {
            paths: Vec::new(),
            next_path_id: 1,
            stream_seq: 0,
            flows: HashMap::new(),
        }
    }
}

impl Destination {
    pub fn path_count(&self) -> usize {
        self.paths.len()
    }

    /// Replaces the set of paths, keeping the state of paths that remain.
    pub fn update_paths(&mut self, infos: Vec<PathInfo>, now: Instant) {
        self.paths
            .retain(|path| infos.iter().any(|info| info.key == path.info.key));
        for info in infos.into_iter().take(MAX_PATHS) {
            if let Some(path) = self.paths.iter_mut().find(|path| path.info.key == info.key) {
                path.info = info;
                continue;
            }
            if self.paths.len() >= MAX_PATHS {
                continue;
            }
            let id = self.allocate_id();
            self.paths.push(SendPath::new(id, info, now));
        }
        let ids: Vec<u8> = self.paths.iter().map(|path| path.id).collect();
        self.flows.retain(|_, (id, _)| ids.contains(id));
    }

    /// Path IDs are not reused soon, so a receiver never mixes the counts of
    /// an old path with a new one.
    fn allocate_id(&mut self) -> u8 {
        loop {
            let id = self.next_path_id;
            self.next_path_id = self.next_path_id.checked_add(1).unwrap_or(1);
            if !self.paths.iter().any(|path| path.id == id) {
                return id;
            }
        }
    }

    /// A path failed to take a packet: forget it until discovery finds it
    /// again.
    pub fn remove_path(&mut self, key: PathKey) {
        self.paths.retain(|path| path.info.key != key);
    }

    /// The unmeasured or broken path that waited longest for a probe, if
    /// one is due.
    fn probe_candidate(&mut self, now: Instant) -> Option<usize> {
        let mut best: Option<(usize, Option<Instant>)> = None;
        for (index, path) in self.paths.iter_mut().enumerate() {
            if path.measured(now) && !path.dead(now) {
                continue;
            }
            if path
                .last_sent
                .is_some_and(|last| now.saturating_duration_since(last) < PROBE_INTERVAL)
            {
                continue;
            }
            let older = match best {
                None => true,
                Some((_, None)) => false,
                Some((_, Some(best_last))) => path.last_sent.is_none_or(|last| last < best_last),
            };
            if older {
                best = Some((index, path.last_sent));
            }
        }
        best.map(|(index, _)| index)
    }

    /// The probe to send now, if a path is due for one. The caller sends a
    /// packet of its own with the returned trailer, which the receiver
    /// counts for the path and drops.
    pub fn take_probe(&mut self, now: Instant) -> Option<Assignment> {
        if self.paths.len() < 2 {
            return None;
        }
        let index = self.probe_candidate(now)?;
        let mut assignment = self.send_on(index, PROBE_LEN, false, true, now);
        assignment.trailer.flags |= FLAG_PROBE;
        Some(assignment)
    }

    /// Picks the path for a packet of `len` bytes. With `ordered`, packets
    /// are spread by expected arrival; otherwise `flow` keeps a flow on one
    /// path.
    pub fn assign(
        &mut self,
        len: usize,
        flow: Option<FlowHash>,
        ordered: bool,
        now: Instant,
    ) -> Option<Assignment> {
        if self.paths.is_empty() {
            return None;
        }
        // Paths that answer, or were not tried yet; if none, those not
        // given up yet; if none, every path.
        let pick = |filter: &dyn Fn(&SendPath) -> bool| -> Vec<usize> {
            (0..self.paths.len())
                .filter(|&index| filter(&self.paths[index]))
                .collect()
        };
        let mut candidates = pick(&|path| !path.suspect(now));
        if candidates.is_empty() {
            candidates = pick(&|path| !path.dead(now));
        }
        if candidates.is_empty() {
            candidates = (0..self.paths.len()).collect();
        }
        if ordered {
            let index = self.earliest_arrival(&candidates, len, false, now);
            Some(self.send_on(index, len, true, false, now))
        } else {
            let index = self.flow_path(&candidates, flow, len, now);
            Some(self.send_on(index, len, false, false, now))
        }
    }

    /// The path where a packet of `len` bytes would arrive first. With
    /// `base`, a path's delay is its round trip without queueing: the
    /// virtual queue stands for this end's own traffic, and a queue that
    /// traffic built along the path drains once it stops, long before the
    /// smoothed round trip shows it.
    fn earliest_arrival(
        &mut self,
        candidates: &[usize],
        len: usize,
        base: bool,
        now: Instant,
    ) -> usize {
        let mut best = (candidates[0], Duration::MAX);
        for &index in candidates {
            let path = &mut self.paths[index];
            let rate = path.rate(now);
            let mut queue = path.next_free.saturating_duration_since(now);
            let rtt = if base {
                // The virtual queue assumes the path drains at the rate
                // measured for it, which a path that only carried this
                // end's light traffic underestimates: no more is queued
                // than its round trip shows.
                let base_rtt = path.base_rtt();
                queue = queue.min(path.rtt().saturating_sub(base_rtt));
                base_rtt
            } else {
                path.rtt()
            };
            let arrival = queue + Duration::from_secs_f64(len as f64 / rate) + rtt / 2;
            if arrival < best.1 {
                best = (index, arrival);
            }
        }
        best.0
    }

    fn flow_path(
        &mut self,
        candidates: &[usize],
        flow: Option<FlowHash>,
        len: usize,
        now: Instant,
    ) -> usize {
        let bucket = flow.map(|flow| {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            flow.hash(&mut hasher);
            hasher.finish() % FLOW_BUCKETS
        });
        let mut paused = false;
        if let Some(bucket) = bucket
            && let Some((id, last)) = self.flows.get_mut(&bucket)
        {
            let idle = now.saturating_duration_since(*last);
            // After a pause longer than the round trip of the path the
            // flow's earlier packets took, they arrived, so another path
            // cannot reorder them. Other paths' round trips do not matter:
            // one swollen by a transfer would keep every flow bound.
            let bound = self.paths.iter().position(|path| path.id == *id);
            let settled = (bound.map_or(DEFAULT_RTT, |index| self.paths[index].rtt())
                + FLOW_SETTLE_MARGIN)
                .min(FLOW_SETTLE_MAX);
            if idle <= settled
                && let Some(index) = bound.filter(|index| candidates.contains(index))
            {
                *last = now;
                return index;
            }
            paused = idle < FLOW_IDLE;
        }
        if paused {
            // A flow that sent before: its next packets likely look like its
            // last ones, so it goes where this one arrives first, which is
            // what the paths' queues and delays show now, not their average
            // load.
            let index = self.earliest_arrival(candidates, len, true, now);
            if let Some(bucket) = bucket {
                self.flows.insert(bucket, (self.paths[index].id, now));
            }
            return index;
        }
        let mut best = (candidates[0], f64::MAX);
        for &index in candidates {
            let path = &mut self.paths[index];
            let weight = path.bandwidth(now).unwrap_or(DEFAULT_RATE).max(MIN_RATE);
            // The share of the path's rate in use; the delay only tells
            // apart paths equally used, such as idle ones.
            let score = path.decayed_load(now) / weight + path.base_rtt().as_secs_f64() * 1e-3;
            if score < best.1 {
                best = (index, score);
            }
        }
        if let Some(bucket) = bucket {
            self.flows.insert(bucket, (self.paths[best.0].id, now));
            if self.flows.len() > FLOW_BUCKETS as usize {
                self.flows
                    .retain(|_, (_, last)| now.saturating_duration_since(*last) < FLOW_IDLE);
            }
        }
        best.0
    }

    fn send_on(
        &mut self,
        index: usize,
        len: usize,
        ordered: bool,
        probe: bool,
        now: Instant,
    ) -> Assignment {
        let stream_seq = if ordered {
            let seq = self.stream_seq;
            self.stream_seq += 1;
            seq as u32
        } else {
            0
        };
        let path = &mut self.paths[index];
        let rate = path.rate(now);
        let start = path.next_free.max(now);
        if start > now {
            // The path is busy at its rate, so its next report shows what
            // the path carries, not what there was to send.
            path.controller.set_limited();
        }
        path.next_free =
            (start + Duration::from_secs_f64(len as f64 / rate)).min(now + MAX_BACKLOG);
        if probe {
            path.probes += 1;
        } else {
            path.loaded = true;
        }
        let path_seq = path.record(len, probe, now);
        Assignment {
            key: path.info.key,
            trailer: Trailer {
                path_id: path.id,
                flags: if ordered { FLAG_ORDERED } else { 0 },
                inner_type: 0,
                path_seq,
                stream_seq,
            },
        }
    }

    pub fn on_feedback(&mut self, sequence: u64, entries: &[PathFeedback], now: Instant) {
        for entry in entries {
            let Some(path) = self.paths.iter_mut().find(|path| path.id == entry.path_id) else {
                continue;
            };
            let sent_at = path.history.sent_at(entry.timing.highest);
            let mut timing = entry.timing;
            if !std::mem::take(&mut path.loaded) {
                // Only probes went out: they time the path, but their few
                // bytes say nothing about its rate.
                timing.received_bytes = 0;
            }
            path.controller
                .on_report(sequence, &entry.report, &timing, sent_at, now);
            path.note_floor_rtt(now);
            if let Some(bandwidth) = path.controller.bandwidth() {
                path.last_bandwidth = Some((bandwidth, now));
            }
            path.last_feedback = Some(now);
            path.unanswered_since = None;
        }
    }

    pub fn stats(&self, now: Instant) -> Vec<PathStats> {
        self.paths
            .iter()
            .map(|path| PathStats {
                id: path.id,
                label: path.info.label.clone(),
                relay: path.info.key.is_relay(),
                bandwidth_bps: path
                    .bandwidth(now)
                    .map_or(0, |bandwidth| (bandwidth * 8.0) as u64),
                rtt_us: path.rtt().as_micros() as u64,
                sent_packets: path.sent_packets,
                sent_bytes: path.sent_bytes,
                probes: path.probes,
                alive: !path.dead(now),
            })
            .collect()
    }
}
