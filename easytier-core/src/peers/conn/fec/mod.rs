//! Connection-local UDP erasure recovery. Original data is delivered without
//! waiting for a coding batch; repair packets cover a bounded sliding window.

pub(crate) mod adaptive;
mod codec;
mod io;
pub(crate) mod pacing;
mod send;
mod wire;

#[cfg(all(test, not(target_family = "wasm")))]
mod tests;

#[cfg(test)]
mod bench;

use std::{
    collections::VecDeque,
    sync::atomic::{AtomicU64, Ordering},
};

use futures::task::AtomicWaker;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::{
    foundation::{
        stats::{CounterHandle, LabelSet, LabelType, MetricName, StatsManager},
        time::Instant,
    },
    packet::{PacketType, UDP_TUNNEL_HEADER_SIZE, ZCPacket},
    proto::{common::Flags, core_peer::peer::PeerConnFecStats},
    socket::udp::MAX_UDP_SESSION_DATAGRAM_SIZE,
};

pub(crate) use io::PeerConnFecIo;

pub(crate) const FEATURE: &str = "udp-fec-v1";
const ENABLED_FEATURE: &str = "udp-fec-enabled";
const KCP_FEATURE: &str = "udp-fec-kcp";
const QUIC_FEATURE: &str = "udp-fec-quic";
/// Understands loss reports and adapts its repair rate to them.
const ADAPTIVE_FEATURE: &str = "udp-fec-adaptive-v1";
const ADAPTIVE_ENABLED_FEATURE: &str = "udp-fec-adaptive-enabled";
/// Sends timed loss reports and can pace its sending by them.
const PACING_FEATURE: &str = "udp-pacing-v1";
const PACING_ENABLED_FEATURE: &str = "udp-pacing-enabled";
// A passive endpoint and forwarded traffic need not use the local TUN MTU.
// Bound the actual frame by the UDP session limit, not by the local MTU.
// This is a datagram limit, not a guarantee about the underlay path MTU.
const MAX_SYMBOL_SIZE: usize =
    MAX_UDP_SESSION_DATAGRAM_SIZE - UDP_TUNNEL_HEADER_SIZE - wire::REPAIR_HEADER_SIZE;
const DELIVERY_WINDOW: usize = 1024;
const EARLY_PACKET_LIMIT: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Waiting,
    Active,
    Disabled,
    Closed,
}

struct DeliveryWindow {
    highest: Option<u64>,
    ids: Box<[Option<u64>]>,
}

impl DeliveryWindow {
    fn new() -> Self {
        Self {
            highest: None,
            ids: vec![None; DELIVERY_WINDOW].into_boxed_slice(),
        }
    }

    fn insert(&mut self, id: u64) -> bool {
        if self
            .highest
            .is_some_and(|highest| id < highest.saturating_sub((DELIVERY_WINDOW - 1) as u64))
        {
            return false;
        }
        let slot = id as usize % DELIVERY_WINDOW;
        if self.ids[slot] == Some(id) {
            return false;
        }
        self.ids[slot] = Some(id);
        self.highest = Some(self.highest.map_or(id, |highest| highest.max(id)));
        true
    }
}

struct Rx {
    decoder: codec::Decoder,
    delivered: DeliveryWindow,
    early: VecDeque<(Instant, ZCPacket)>,
}

impl Rx {
    fn new() -> Self {
        Self {
            decoder: codec::Decoder::new(MAX_SYMBOL_SIZE),
            delivered: DeliveryWindow::new(),
            early: VecDeque::new(),
        }
    }
}

/// Loss reports of one connection. The meter measures what this end receives
/// and reports it; the peer's reports set this end's repair rate, its pacing
/// rate, or both, as negotiated.
#[derive(Default)]
struct Adaptive {
    meter: adaptive::LossMeter,
    controller: adaptive::Controller,
    adapt_repairs: bool,
    pacing: Option<Pacing>,
    next_report: u64,
    reports_tx: u64,
}

#[derive(Default)]
struct Pacing {
    controller: pacing::RateController,
    history: pacing::SendHistory,
}

struct State {
    phase: Phase,
    rx: Option<Rx>,
    adaptive: Option<Adaptive>,
    encode_kcp: bool,
    encode_quic: bool,
    stats: PeerConnFecStats,
    metrics: Option<PeerConnFecMetrics>,
}

pub(crate) struct PeerConnFecMetrics {
    tx_sources: CounterHandle,
    tx_source_bytes: CounterHandle,
    tx_repairs: CounterHandle,
    tx_repair_bytes: CounterHandle,
    rx_sources: CounterHandle,
    rx_source_bytes: CounterHandle,
    rx_repairs: CounterHandle,
    rx_repair_bytes: CounterHandle,
    recovered: CounterHandle,
}

impl PeerConnFecMetrics {
    pub(crate) fn new(stats_manager: &StatsManager, network_name: String) -> Self {
        let labels = LabelSet::new().with_label_type(LabelType::NetworkName(network_name));
        let counter = |name| stats_manager.get_counter(name, labels.clone());
        Self {
            tx_sources: counter(MetricName::UdpFecSourcePacketsTx),
            tx_source_bytes: counter(MetricName::UdpFecSourceBytesTx),
            tx_repairs: counter(MetricName::UdpFecRepairPacketsTx),
            tx_repair_bytes: counter(MetricName::UdpFecRepairBytesTx),
            rx_sources: counter(MetricName::UdpFecSourcePacketsRx),
            rx_source_bytes: counter(MetricName::UdpFecSourceBytesRx),
            rx_repairs: counter(MetricName::UdpFecRepairPacketsRx),
            rx_repair_bytes: counter(MetricName::UdpFecRepairBytesRx),
            recovered: counter(MetricName::UdpFecPacketsRecovered),
        }
    }
}

pub(crate) struct PeerConnFec {
    state: Mutex<State>,
    writer_wake: Notify,
    reader_wake: AtomicWaker,
    local_features: Vec<String>,
    /// Bytes of every frame received, for the timing of loss reports.
    rx_bytes: AtomicU64,
}

impl PeerConnFec {
    pub(crate) fn new(flags: &Flags, metrics: Option<PeerConnFecMetrics>) -> Self {
        let mut local_features = vec![
            FEATURE.to_owned(),
            ADAPTIVE_FEATURE.to_owned(),
            PACING_FEATURE.to_owned(),
        ];
        for (enabled, feature) in [
            (flags.enable_udp_fec, ENABLED_FEATURE),
            (flags.enable_udp_fec_kcp, KCP_FEATURE),
            (flags.enable_udp_fec_quic, QUIC_FEATURE),
            (flags.enable_udp_fec_adaptive, ADAPTIVE_ENABLED_FEATURE),
            (flags.enable_udp_pacing, PACING_ENABLED_FEATURE),
        ] {
            if enabled {
                local_features.push(feature.to_owned());
            }
        }
        Self {
            state: Mutex::new(State {
                phase: Phase::Waiting,
                // Every UDP connection can negotiate FEC, but ordinary
                // connections do not allocate a decoder or delivery window.
                rx: None,
                adaptive: None,
                encode_kcp: flags.enable_udp_fec_kcp,
                encode_quic: flags.enable_udp_fec_quic,
                stats: PeerConnFecStats::default(),
                metrics,
            }),
            writer_wake: Notify::new(),
            reader_wake: AtomicWaker::new(),
            local_features,
            rx_bytes: AtomicU64::new(0),
        }
    }

    pub(crate) fn local_features(&self) -> &[String] {
        &self.local_features
    }

    pub(crate) fn set_remote_features(&self, features: &[String]) {
        let mut state = self.state.lock();
        if state.phase != Phase::Waiting {
            return;
        }
        // Capability is independent of policy. Either endpoint can request
        // bidirectional protection, but an older peer must never see FEC frames.
        let supports = features.iter().any(|feature| feature == FEATURE);
        let requested = self
            .local_features
            .iter()
            .chain(features)
            .any(|feature| feature == ENABLED_FEATURE);
        if supports && requested {
            state.phase = Phase::Active;
            state.rx.get_or_insert_with(Rx::new);
            state.encode_kcp |= features.iter().any(|feature| feature == KCP_FEATURE);
            state.encode_quic |= features.iter().any(|feature| feature == QUIC_FEATURE);
            state.stats.active = true;
            // Like FEC itself, one end's request is enough once both ends
            // understand loss reports. Both ends reach the same result, so
            // each reports exactly when the other expects reports.
            let negotiated = |capability: &str, request: &str| {
                features.iter().any(|feature| feature == capability)
                    && self
                        .local_features
                        .iter()
                        .chain(features)
                        .any(|feature| feature == request)
            };
            let adapt_repairs = negotiated(ADAPTIVE_FEATURE, ADAPTIVE_ENABLED_FEATURE);
            let pacing = negotiated(PACING_FEATURE, PACING_ENABLED_FEATURE);
            if adapt_repairs || pacing {
                state.adaptive = Some(Adaptive {
                    adapt_repairs,
                    pacing: pacing.then(Pacing::default),
                    ..Default::default()
                });
                state.stats.adaptive = adapt_repairs;
                state.stats.pacing = pacing;
            }
        } else {
            state.phase = Phase::Disabled;
            state.rx = None;
        }
        drop(state);
        self.writer_wake.notify_one();
        self.reader_wake.wake();
    }

    pub(crate) fn stats(&self) -> PeerConnFecStats {
        let state = self.state.lock();
        let mut stats = state.stats;
        if let Some(adaptive) = &state.adaptive {
            let controller = &adaptive.controller;
            if adaptive.adapt_repairs {
                stats.redundancy_percent = (controller.current() * 100 / send::BATCH_SIZE) as u32;
            }
            stats.peer_random_loss_permille = (controller.random_loss() * 1000.0).round() as u32;
            stats.peer_burst_loss_permille = (controller.burst_loss() * 1000.0).round() as u32;
            stats.loss_reports_rx = controller.reports();
            stats.loss_reports_tx = adaptive.reports_tx;
            if let Some(pacing) = &adaptive.pacing {
                let controller = &pacing.controller;
                let bits = |rate: f64| (rate * 8.0).round() as u64;
                stats.bandwidth_estimate_bps = controller.bandwidth().map_or(0, bits);
                stats.min_rtt_us = controller
                    .min_rtt()
                    .map_or(0, |rtt| rtt.as_micros().try_into().unwrap_or(u32::MAX));
                stats.rtt_us = controller
                    .rtt()
                    .map_or(0, |rtt| rtt.as_micros().try_into().unwrap_or(u32::MAX));
                stats.pacing_congestion_events = controller.congestion_events();
            }
        }
        stats
    }

    /// The rate to pace sending at, in bytes per second; none if unpaced.
    fn pacing_rate(&self, now: Instant) -> Option<f64> {
        let mut state = self.state.lock();
        if state.phase != Phase::Active {
            return None;
        }
        let rate = state
            .adaptive
            .as_mut()?
            .pacing
            .as_mut()?
            .controller
            .pacing_rate(now);
        state.stats.pacing_rate_bps = rate.map_or(0, |rate| (rate * 8.0).round() as u64);
        rate
    }

    /// The writer held a packet back for the pacer.
    fn set_pacing_limited(&self) {
        if let Some(pacing) = self
            .state
            .lock()
            .adaptive
            .as_mut()
            .and_then(|adaptive| adaptive.pacing.as_mut())
        {
            pacing.controller.set_limited();
        }
    }

    /// A source frame went out.
    fn sent_source(&self, id: u64, now: Instant) {
        if let Some(pacing) = self
            .state
            .lock()
            .adaptive
            .as_mut()
            .and_then(|adaptive| adaptive.pacing.as_mut())
        {
            pacing.history.record(id, now);
        }
    }

    /// Counts a frame received on the connection, of any kind.
    fn received_bytes(&self, bytes: usize) {
        self.rx_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Repairs per full batch this end should send now.
    fn repairs_per_batch(&self, now: Instant) -> usize {
        let mut state = self.state.lock();
        let active = state.phase == Phase::Active;
        match state.adaptive.as_mut() {
            Some(adaptive) if active && adaptive.adapt_repairs => adaptive.controller.repairs(now),
            _ => adaptive::DEFAULT_REPAIRS,
        }
    }

    /// A loss report for the peer, once one is due.
    fn take_report(&self, now: Instant) -> Option<ZCPacket> {
        let mut state = self.state.lock();
        if state.phase != Phase::Active {
            return None;
        }
        let adaptive = state.adaptive.as_mut()?;
        let (report, timing) = adaptive
            .meter
            .take_report(now, self.rx_bytes.load(Ordering::Relaxed))?;
        let sequence = adaptive.next_report;
        adaptive.next_report += 1;
        adaptive.reports_tx += 1;
        Some(wire::wrap_feedback(sequence, &report, Some(&timing)))
    }

    fn active(&self) -> bool {
        self.state.lock().phase == Phase::Active
    }

    fn should_encode(&self, packet: &ZCPacket) -> bool {
        let Some(header) = packet.peer_manager_header() else {
            return false;
        };
        let state = self.state.lock();
        state.phase == Phase::Active
            && match header.packet_type {
                // Multipath only wraps data packets, so its packets are
                // protected like the data they carry.
                kind if kind == PacketType::Data as u8
                    || kind == PacketType::MultipathData as u8 =>
                {
                    true
                }
                kind if kind == PacketType::KcpSrc as u8 || kind == PacketType::KcpDst as u8 => {
                    state.encode_kcp
                }
                kind if kind == PacketType::QuicSrc as u8 || kind == PacketType::QuicDst as u8 => {
                    state.encode_quic
                }
                _ => false,
            }
    }

    fn closed(&self) -> bool {
        self.state.lock().phase == Phase::Closed
    }

    fn close(&self) {
        let mut state = self.state.lock();
        state.phase = Phase::Closed;
        state.stats.active = false;
        state.rx = None;
        drop(state);
        self.reader_wake.wake();
        self.writer_wake.notify_one();
    }

    fn deadline(&self) -> Option<Instant> {
        let state = self.state.lock();
        let rx = state.rx.as_ref()?;
        rx.decoder
            .deadline()
            .into_iter()
            .chain(
                rx.early
                    .front()
                    .map(|(at, _)| *at + codec::RECOVERY_LIFETIME),
            )
            .chain(
                state
                    .adaptive
                    .as_ref()
                    .and_then(|adaptive| adaptive.meter.deadline()),
            )
            .min()
    }

    fn expire(&self, now: Instant) {
        let mut state = self.state.lock();
        if let Some(rx) = state.rx.as_mut() {
            rx.decoder.expire(now);
            while rx
                .early
                .front()
                .is_some_and(|(at, _)| *at + codec::RECOVERY_LIFETIME <= now)
            {
                rx.early.pop_front();
            }
        }
    }

    fn receive(&self, packet: ZCPacket, now: Instant) -> Option<ZCPacket> {
        let mut state = self.state.lock();
        if wire::classify(&packet) == wire::FrameKind::Invalid {
            state.stats.invalid_packets += 1;
            return None;
        }
        let result = match state.phase {
            Phase::Active => Self::decode(&mut state, packet, now),
            Phase::Waiting => {
                // A datagram may overtake the last handshake packet. Keep a
                // bounded queue while allowing handshake/control packets through.
                if packet.tunnel_payload().len()
                    <= MAX_UDP_SESSION_DATAGRAM_SIZE - UDP_TUNNEL_HEADER_SIZE
                {
                    let rx = state.rx.get_or_insert_with(Rx::new);
                    if rx.early.len() < EARLY_PACKET_LIMIT {
                        rx.early.push_back((now, packet));
                    }
                }
                None
            }
            Phase::Disabled => {
                // Without FEC there is nothing to report on; same as before
                // feedback frames existed.
                if wire::classify(&packet) == wire::FrameKind::Feedback {
                    state.stats.invalid_packets += 1;
                }
                None
            }
            Phase::Closed => None,
        };
        drop(state);
        self.writer_wake.notify_one();
        result
    }

    fn decode(state: &mut State, packet: ZCPacket, now: Instant) -> Option<ZCPacket> {
        let rx = state.rx.as_mut()?;
        rx.decoder.expire(now);
        let kind = wire::classify(&packet);
        if kind == wire::FrameKind::Feedback {
            match (state.adaptive.as_mut(), wire::parse_feedback(&packet)) {
                (Some(adaptive), Some((sequence, report, timing))) => {
                    adaptive.controller.on_report(sequence, &report, now);
                    if let (Some(pacing), Some(timing)) = (adaptive.pacing.as_mut(), timing) {
                        let sent_at = pacing.history.sent_at(timing.highest);
                        pacing
                            .controller
                            .on_report(sequence, &report, &timing, sent_at, now);
                    }
                }
                _ => state.stats.invalid_packets += 1,
            }
            return None;
        }
        if kind == wire::FrameKind::Source {
            let Some((id, peer)) = wire::parse_source(&packet, MAX_SYMBOL_SIZE) else {
                state.stats.invalid_packets += 1;
                return None;
            };
            state.stats.rx_sources += 1;
            if let Some(metrics) = &state.metrics {
                metrics.rx_sources.inc();
                metrics
                    .rx_source_bytes
                    .add(packet.tunnel_payload().len() as u64);
            }
            rx.decoder.source(id, peer, now);
            if rx.delivered.insert(id) {
                if let Some(adaptive) = state.adaptive.as_mut() {
                    adaptive.meter.on_source(id, now);
                }
                wire::restore_peer(peer)
            } else {
                state.stats.duplicates += 1;
                None
            }
        } else {
            let Some((first, count, repair, symbol)) = wire::parse_repair(&packet, MAX_SYMBOL_SIZE)
            else {
                state.stats.invalid_packets += 1;
                return None;
            };
            state.stats.rx_repairs += 1;
            if let Some(metrics) = &state.metrics {
                metrics.rx_repairs.inc();
                metrics
                    .rx_repair_bytes
                    .add(packet.tunnel_payload().len() as u64);
            }
            rx.decoder.repair(first, count, repair, symbol, now);
            None
        }
    }

    fn take_received(&self, now: Instant) -> Option<ZCPacket> {
        let mut state = self.state.lock();
        if state.phase != Phase::Active {
            return None;
        }
        loop {
            let rx = state.rx.as_mut()?;
            rx.decoder.expire(now);
            while let Some((id, peer, _)) = rx.decoder.take_recovered() {
                let Some(packet) = wire::restore_peer(peer) else {
                    continue;
                };
                if rx.delivered.insert(id) {
                    if let Some(adaptive) = state.adaptive.as_mut() {
                        adaptive.meter.on_recovered();
                    }
                    state.stats.recovered += 1;
                    if let Some(metrics) = &state.metrics {
                        metrics.recovered.inc();
                    }
                    return Some(packet);
                }
            }
            let (at, packet) = rx.early.pop_front()?;
            if at + codec::RECOVERY_LIFETIME <= now {
                continue;
            }
            if let Some(packet) = Self::decode(&mut state, packet, at) {
                return Some(packet);
            }
        }
    }
}
