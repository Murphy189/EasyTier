//! The receive side of one source: what each path delivered, and the order
//! of packets that the sender spread over several paths.
//!
//! Each path has a loss meter like the one of an FEC connection. Its reports
//! go back to the sender, which sizes each path's share from them.
//!
//! Ordered packets wait until the packets before them arrived, or until a
//! hold time passed. The hold time follows how late gaps are actually
//! filled: the fill delays of recent gaps, and any packet that arrived after
//! its gap was given up, which lengthens the hold at once. A packet that
//! arrives after its gap was given up is still delivered, just out of order.

use std::collections::{BTreeMap, HashMap, VecDeque};

use crate::{
    foundation::time::{Duration, Instant},
    packet::ZCPacket,
    peers::conn::fec::adaptive::LossMeter,
};

use super::wire::{PathFeedback, Trailer, extend_seq};

/// The shortest and longest time a packet waits for an earlier one.
const MIN_HOLD: Duration = Duration::from_millis(2);
const MAX_HOLD: Duration = Duration::from_millis(300);
/// The hold before any gap was measured.
const INITIAL_HOLD: Duration = Duration::from_millis(40);
/// How fast a long hold shrinks once gaps fill faster again.
const DELAY_HALF_LIFE: Duration = Duration::from_secs(2);
/// Packets kept while waiting; more give up the oldest gap.
const MAX_BUFFERED: usize = 4096;
/// Gaps given up recently, to recognise packets that arrive after them.
const SKIPPED_RANGES: usize = 64;
/// A packet this far before the expected one means the sender started a
/// new stream, for example after it restarted.
const RESTART_DISTANCE: u64 = 1 << 16;
/// Path meters idle this long are dropped.
const PATH_IDLE: Duration = Duration::from_secs(30);

struct PathMeter {
    meter: LossMeter,
    highest: Option<u64>,
    bytes: u64,
    last_seen: Instant,
}

/// Restores the sender's order of ordered packets.
pub(crate) struct Reorder {
    next: Option<u64>,
    highest: Option<u64>,
    buffer: BTreeMap<u64, (ZCPacket, Instant)>,
    /// Buffered sequence numbers in arrival order; entries already delivered
    /// are dropped lazily.
    arrivals: VecDeque<(u64, Instant)>,
    /// Recent gap fill delays, decaying; the hold follows it.
    delay: Duration,
    delay_at: Option<Instant>,
    skipped: VecDeque<(u64, u64, Instant)>,
    /// A packet was delivered. Until then the stream's start is not known:
    /// the first packet to arrive may have left after one still on a slower
    /// path.
    started: bool,
    pub stats: ReorderStats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReorderStats {
    pub in_order: u64,
    pub reordered: u64,
    pub late: u64,
    pub gaps_skipped: u64,
}

impl Default for Reorder {
    fn default() -> Self {
        Self {
            next: None,
            highest: None,
            buffer: BTreeMap::new(),
            arrivals: VecDeque::new(),
            delay: INITIAL_HOLD.mul_f64(2.0 / 3.0),
            delay_at: None,
            skipped: VecDeque::new(),
            started: false,
            stats: ReorderStats::default(),
        }
    }
}

impl Reorder {
    pub fn hold(&self) -> Duration {
        (self.delay.mul_f64(1.5) + Duration::from_millis(1)).clamp(MIN_HOLD, MAX_HOLD)
    }

    /// Lets the hold shrink with time, so one slow gap does not keep it
    /// long after the paths got faster.
    fn decay(&mut self, now: Instant) {
        if let Some(at) = self.delay_at {
            let elapsed = now.saturating_duration_since(at).as_secs_f64();
            self.delay = self
                .delay
                .mul_f64(0.5f64.powf(elapsed / DELAY_HALF_LIFE.as_secs_f64()));
        }
        self.delay_at = Some(now);
    }

    fn observe_delay(&mut self, delay: Duration, now: Instant) {
        self.decay(now);
        // Follow increases at once, decreases slowly.
        self.delay = if delay >= self.delay {
            delay
        } else {
            self.delay.mul_f64(0.98) + delay.mul_f64(0.02)
        };
    }

    fn drain(&mut self, out: &mut Vec<ZCPacket>) {
        while let Some(next) = self.next
            && let Some((packet, _)) = self.buffer.remove(&next)
        {
            self.started = true;
            out.push(packet);
            self.next = Some(next + 1);
        }
    }

    /// Accepts an ordered packet and returns what can now be delivered.
    pub fn push(&mut self, seq: u32, packet: ZCPacket, now: Instant, out: &mut Vec<ZCPacket>) {
        let mut seq = extend_seq(self.highest, seq);
        if self
            .next
            .is_some_and(|next| seq.saturating_add(RESTART_DISTANCE) < next)
        {
            let stats = self.stats;
            let delay = self.delay;
            // Deliver what waited for the old stream, then start over.
            self.next = self.buffer.first_key_value().map(|(&first, _)| first);
            self.drain(out);
            let leftover: Vec<_> = std::mem::take(&mut self.buffer).into_values().collect();
            out.extend(leftover.into_iter().map(|(packet, _)| packet));
            *self = Self {
                stats,
                delay,
                ..Self::default()
            };
            seq = extend_seq(None, seq as u32);
        }
        self.highest = Some(self.highest.map_or(seq, |highest| highest.max(seq)));
        let mut next = match self.next {
            Some(next) => next,
            // The sender numbers from zero: nothing can precede packet 0.
            None if seq == 0 => *self.next.insert(0),
            None => {
                // Joined a running stream: the first packet waits like any
                // other, in case an earlier one is still on its way.
                self.next = Some(seq);
                self.buffer.insert(seq, (packet, now));
                self.arrivals.push_back((seq, now));
                return;
            }
        };
        if seq < next && !self.started {
            self.next = Some(seq);
            next = seq;
        }
        if seq < next {
            // Its gap was given up already: deliver it now, and wait longer
            // for the next gap.
            self.stats.late += 1;
            if let Some(&(_, _, given_up)) = self
                .skipped
                .iter()
                .find(|(start, end, _)| (*start..*end).contains(&seq))
            {
                let late_by = now.saturating_duration_since(given_up) + self.hold();
                self.observe_delay(late_by, now);
            }
            out.push(packet);
            return;
        }
        if seq == next {
            if let Some(waiting_since) = self.oldest() {
                // This packet filled the gap that the buffered ones waited on.
                let delay = now.saturating_duration_since(waiting_since);
                self.observe_delay(delay, now);
                self.stats.reordered += 1;
            } else {
                self.stats.in_order += 1;
            }
            self.started = true;
            out.push(packet);
            self.next = Some(next + 1);
            self.drain(out);
            return;
        }
        if let std::collections::btree_map::Entry::Vacant(entry) = self.buffer.entry(seq) {
            entry.insert((packet, now));
            self.arrivals.push_back((seq, now));
        }
        if self.buffer.len() > MAX_BUFFERED {
            self.give_up(now, out);
        }
    }

    /// Gives up the gap before the first buffered packet.
    fn give_up(&mut self, now: Instant, out: &mut Vec<ZCPacket>) {
        let Some((&first, _)) = self.buffer.first_key_value() else {
            return;
        };
        if let Some(next) = self.next
            && first > next
        {
            self.skipped.push_back((next, first, now));
            while self.skipped.len() > SKIPPED_RANGES {
                self.skipped.pop_front();
            }
            self.stats.gaps_skipped += 1;
        }
        self.next = Some(first);
        self.drain(out);
    }

    /// When the longest waiting packet arrived.
    fn oldest(&mut self) -> Option<Instant> {
        while let Some(&(seq, since)) = self.arrivals.front() {
            if self.buffer.contains_key(&seq) {
                return Some(since);
            }
            self.arrivals.pop_front();
        }
        None
    }

    /// When the longest waiting packet stops waiting, if any waits.
    pub fn deadline(&mut self) -> Option<Instant> {
        let hold = self.hold();
        self.oldest().map(|since| since + hold)
    }

    /// Delivers packets that waited longer than the hold.
    pub fn expire(&mut self, now: Instant, out: &mut Vec<ZCPacket>) {
        self.decay(now);
        while self.deadline().is_some_and(|deadline| deadline <= now) {
            self.give_up(now, out);
        }
    }

    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }
}

/// The receive state for one source peer.
pub(crate) struct Source {
    paths: HashMap<u8, PathMeter>,
    feedback_seq: u64,
    pub reorder: Reorder,
    pub last_seen: Instant,
    pub received_packets: u64,
    pub received_bytes: u64,
}

impl Source {
    pub fn new(now: Instant) -> Self {
        Self {
            paths: HashMap::new(),
            feedback_seq: 0,
            reorder: Reorder::default(),
            last_seen: now,
            received_packets: 0,
            received_bytes: 0,
        }
    }

    /// Accepts a multipath packet whose trailer was removed, and returns the
    /// packets that can be delivered now.
    pub fn on_packet(
        &mut self,
        trailer: &Trailer,
        packet: ZCPacket,
        len: usize,
        now: Instant,
        out: &mut Vec<ZCPacket>,
    ) {
        self.last_seen = now;
        self.received_packets += 1;
        self.received_bytes += len as u64;
        let path = self
            .paths
            .entry(trailer.path_id)
            .or_insert_with(|| PathMeter {
                meter: LossMeter::default(),
                highest: None,
                bytes: 0,
                last_seen: now,
            });
        let seq = extend_seq(path.highest, trailer.path_seq);
        if path.highest.is_none_or(|highest| seq > highest) {
            path.highest = Some(seq);
        }
        path.meter.on_source(seq, now);
        path.bytes += len as u64;
        path.last_seen = now;

        if trailer.probe() {
            // Counted for its path above; it carries nothing to deliver.
        } else if trailer.ordered() {
            self.reorder.push(trailer.stream_seq, packet, now, out);
        } else {
            out.push(packet);
        }
    }

    /// When the next report or ordering decision is due.
    pub fn deadline(&mut self) -> Option<Instant> {
        let reorder = self.reorder.deadline();
        self.paths
            .values()
            .filter_map(|path| path.meter.deadline())
            .chain(reorder)
            .min()
    }

    /// Reports for the paths whose report is due.
    pub fn take_feedback(&mut self, now: Instant) -> Option<(u64, Vec<PathFeedback>)> {
        self.paths
            .retain(|_, path| now.saturating_duration_since(path.last_seen) < PATH_IDLE);
        let entries: Vec<PathFeedback> = self
            .paths
            .iter_mut()
            .filter_map(|(&path_id, path)| {
                let (report, timing) = path.meter.take_report(now, path.bytes)?;
                Some(PathFeedback {
                    path_id,
                    report,
                    timing,
                })
            })
            .collect();
        if entries.is_empty() {
            return None;
        }
        self.feedback_seq += 1;
        Some((self.feedback_seq, entries))
    }

    pub fn path_count(&self) -> usize {
        self.paths.len()
    }
}
