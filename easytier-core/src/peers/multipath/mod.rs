//! Multipath transmission: sending the data of one destination over several
//! paths at once.
//!
//! A destination can be reached over each of its own connections (IPv4 and
//! IPv6, or through different local interfaces), through a directly
//! connected peer that forwards to it, and through the public server this
//! node joined as a foreign client. With multipath enabled, data packets to
//! a destination that supports it are spread over all of these, in
//! proportion to what each path is measured to deliver. See
//! `docs/multipath-design.md` for the design.
//!
//! The sender decides everything: the receiver only measures each path,
//! reports back, and restores the order where the sender asks for it. A
//! node therefore supports multipath as a receiver whatever its own
//! settings, and advertises that in its feature flags.

pub mod links;
pub(crate) mod receiver;
pub(crate) mod sender;
pub(crate) mod wire;

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    sync::atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;

use crate::{
    config::PeerId,
    foundation::time::{Duration, Instant},
    packet::{FlowHash, PacketType, ZCPacket},
};

pub use receiver::ReorderStats;
use receiver::Source;
pub use sender::PathStats;
use sender::{Assignment, Destination, PathInfo, PathKey};
use wire::{Trailer, add_trailer, decode_feedback, take_trailer};

/// How often a destination's paths are looked up again while it is sent to.
const PATH_REFRESH: Duration = Duration::from_secs(1);
/// Destinations and sources idle this long are forgotten.
const IDLE: Duration = Duration::from_secs(60);

/// The multipath settings of this node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct MultipathConfig {
    /// Spread data packets over several paths: set when any of `ip`,
    /// `relay` and `multi_nic` is.
    pub enabled: bool,
    /// Spread single packets and restore their order at the receiver,
    /// instead of keeping each flow on one path.
    pub packet_level: bool,
    /// Let relay paths take part.
    pub relay: bool,
    /// Connect multipath peers over both IPv4 and IPv6.
    pub ip: bool,
    /// Connect multipath peers from every local interface.
    pub multi_nic: bool,
}

impl MultipathConfig {
    pub fn from_flags(flags: &crate::proto::common::Flags) -> Self {
        let ip = flags.enable_multipath_ip;
        let relay = flags.enable_multipath_relay;
        let multi_nic = flags.enable_multipath_multi_nic;
        Self {
            enabled: ip || relay || multi_nic,
            packet_level: flags.multipath_packet_level,
            relay,
            ip,
            multi_nic,
        }
    }

    /// Whether this node opens more direct connections than one per peer.
    pub fn plans_links(&self) -> bool {
        self.ip || self.multi_nic
    }
}

struct DestinationState {
    destination: Destination,
    /// The destination advertises multipath support.
    capable: bool,
    refreshed: Option<Instant>,
    last_used: Instant,
}

/// Multipath statistics of one destination.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DestinationStats {
    pub peer_id: PeerId,
    pub paths: Vec<PathStats>,
}

/// Multipath statistics of one source.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SourceStats {
    pub peer_id: PeerId,
    pub paths: usize,
    pub received_packets: u64,
    pub buffered: usize,
    pub hold_us: u64,
    pub reorder: ReorderStats,
}

/// What this node sends and receives over multipath.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MultipathStats {
    pub destinations: Vec<DestinationStats>,
    pub sources: Vec<SourceStats>,
}

/// Work the receive side has for the packet router.
#[derive(Default)]
pub(crate) struct Released {
    /// Packets to deliver locally, in order.
    pub packets: Vec<ZCPacket>,
    /// Feedback frames to send: the source peer and the frame.
    pub feedback: Vec<(PeerId, Vec<u8>)>,
}

pub(crate) struct Multipath {
    enabled: AtomicBool,
    config: Mutex<MultipathConfig>,
    destinations: Mutex<HashMap<PeerId, DestinationState>>,
    sources: Mutex<HashMap<PeerId, Source>>,
}

impl Multipath {
    pub fn new(config: MultipathConfig) -> Self {
        Self {
            enabled: AtomicBool::new(config.enabled),
            config: Mutex::new(config),
            destinations: Mutex::new(HashMap::new()),
            sources: Mutex::new(HashMap::new()),
        }
    }

    pub fn set_config(&self, config: MultipathConfig) {
        self.enabled.store(config.enabled, Ordering::Relaxed);
        *self.config.lock() = config;
        if !config.enabled {
            self.destinations.lock().clear();
        }
    }

    /// Whether this node sends over multiple paths at all; cheap.
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Whether the paths of `dst` should be looked up again.
    pub fn needs_refresh(&self, dst: PeerId, now: Instant) -> bool {
        self.destinations.lock().get(&dst).is_none_or(|state| {
            state
                .refreshed
                .is_none_or(|at| now.saturating_duration_since(at) >= PATH_REFRESH)
        })
    }

    pub fn set_paths(&self, dst: PeerId, capable: bool, paths: Vec<PathInfo>, now: Instant) {
        let mut destinations = self.destinations.lock();
        destinations.retain(|_, state| now.saturating_duration_since(state.last_used) < IDLE);
        let state = destinations.entry(dst).or_insert_with(|| DestinationState {
            destination: Destination::default(),
            capable,
            refreshed: None,
            last_used: now,
        });
        state.capable = capable;
        state.refreshed = Some(now);
        state.destination.update_paths(paths, now);
    }

    /// Whether data to `dst` goes over multiple paths now.
    pub fn active(&self, dst: PeerId) -> bool {
        self.destinations
            .lock()
            .get(&dst)
            .is_some_and(|state| state.capable && state.destination.path_count() > 1)
    }

    /// Picks the path of one packet and adds the trailer that says so. The
    /// packet must be compressed already and not yet encrypted. Returns
    /// `None`, leaving the packet unchanged, if multipath is not active.
    pub fn prepare(
        &self,
        dst: PeerId,
        packet: &mut ZCPacket,
        flow: Option<FlowHash>,
        now: Instant,
    ) -> Option<PathKey> {
        let inner_type = packet.peer_manager_header()?.packet_type;
        let ordered = self.config.lock().packet_level;
        let Assignment { key, mut trailer } = {
            let mut destinations = self.destinations.lock();
            let state = destinations.get_mut(&dst)?;
            if !state.capable || state.destination.path_count() < 2 {
                return None;
            }
            state.last_used = now;
            state
                .destination
                .assign(packet.buf_len(), flow, ordered, now)?
        };
        trailer.inner_type = inner_type;
        add_trailer(packet, &trailer);
        Some(key)
    }

    /// A path could not take a packet.
    /// A probe packet from `src` to `dst` and the path to send it on, if a
    /// path of `dst` is due for one.
    pub fn take_probe(
        &self,
        src: PeerId,
        dst: PeerId,
        now: Instant,
    ) -> Option<(PathKey, ZCPacket)> {
        let Assignment { key, mut trailer } = {
            let mut destinations = self.destinations.lock();
            let state = destinations.get_mut(&dst)?;
            if !state.capable {
                return None;
            }
            state.destination.take_probe(now)?
        };
        trailer.inner_type = PacketType::Data as u8;
        let mut packet = ZCPacket::new_with_payload(&[]);
        packet.fill_peer_manager_hdr(src, dst, PacketType::Data as u8);
        add_trailer(&mut packet, &trailer);
        Some((key, packet))
    }

    pub fn path_failed(&self, dst: PeerId, key: PathKey) {
        if let Some(state) = self.destinations.lock().get_mut(&dst) {
            state.destination.remove_path(key);
        }
    }

    /// Handles a multipath data packet addressed to this node, after
    /// decryption. Returns `Err` with the packet if it is not one.
    pub fn on_data(
        &self,
        src: PeerId,
        mut packet: ZCPacket,
        now: Instant,
    ) -> Result<Vec<ZCPacket>, ZCPacket> {
        let len = packet.buf_len();
        let Some(trailer): Option<Trailer> = take_trailer(&mut packet) else {
            return Err(packet);
        };
        let mut out = Vec::new();
        let mut sources = self.sources.lock();
        sources
            .entry(src)
            .or_insert_with(|| Source::new(now))
            .on_packet(&trailer, packet, len, now, &mut out);
        Ok(out)
    }

    /// Handles a feedback frame from `src`, a receiver of our data.
    pub fn on_feedback(&self, src: PeerId, payload: &[u8], now: Instant) {
        let Some((sequence, entries)) = decode_feedback(payload) else {
            return;
        };
        if let Some(state) = self.destinations.lock().get_mut(&src) {
            state.destination.on_feedback(sequence, &entries, now);
        }
    }

    /// When [`Self::poll`] has something to do next.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.sources
            .lock()
            .values_mut()
            .filter_map(Source::deadline)
            .min()
    }

    /// Delivers packets that waited long enough, and collects due feedback.
    pub fn poll(&self, now: Instant) -> Released {
        let mut released = Released::default();
        let mut sources = self.sources.lock();
        sources.retain(|_, source| now.saturating_duration_since(source.last_seen) < IDLE);
        for (&peer_id, source) in sources.iter_mut() {
            source.reorder.expire(now, &mut released.packets);
            if let Some((sequence, entries)) = source.take_feedback(now) {
                released
                    .feedback
                    .push((peer_id, wire::encode_feedback(sequence, &entries)));
            }
        }
        released
    }

    /// Feedback that is due now for `src`, checked after each packet so
    /// reports do not wait for the timer.
    pub fn take_feedback(&self, src: PeerId, now: Instant) -> Option<Vec<u8>> {
        let mut sources = self.sources.lock();
        let (sequence, entries) = sources.get_mut(&src)?.take_feedback(now)?;
        Some(wire::encode_feedback(sequence, &entries))
    }

    pub fn stats(&self, now: Instant) -> MultipathStats {
        MultipathStats {
            destinations: self.destination_stats(now),
            sources: self.source_stats(),
        }
    }

    pub fn destination_stats(&self, now: Instant) -> Vec<DestinationStats> {
        self.destinations
            .lock()
            .iter()
            .filter(|(_, state)| state.capable && state.destination.path_count() > 1)
            .map(|(&peer_id, state)| DestinationStats {
                peer_id,
                paths: state.destination.stats(now),
            })
            .collect()
    }

    pub fn source_stats(&self) -> Vec<SourceStats> {
        self.sources
            .lock()
            .iter()
            .map(|(&peer_id, source)| SourceStats {
                peer_id,
                paths: source.path_count(),
                received_packets: source.received_packets,
                buffered: source.reorder.buffered(),
                hold_us: source.reorder.hold().as_micros() as u64,
                reorder: source.reorder.stats,
            })
            .collect()
    }
}

/// Builds a feedback packet from this node to `dst`.
pub(crate) fn feedback_packet(my_peer_id: PeerId, dst: PeerId, frame: &[u8]) -> ZCPacket {
    let mut packet = ZCPacket::new_with_payload(frame);
    packet.fill_peer_manager_hdr(my_peer_id, dst, PacketType::MultipathFeedback as u8);
    packet
}
