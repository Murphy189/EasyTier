//! Tests of the multipath scheduler and receiver against simulated paths.

use crate::{
    foundation::time::{Duration, Instant},
    packet::{PacketType, ZCPacket},
};

use super::{
    receiver::Reorder,
    sender::{Destination, PathInfo, PathKey},
};

fn data(seq: u32) -> ZCPacket {
    let mut packet = ZCPacket::new_with_payload(&seq.to_be_bytes());
    packet.fill_peer_manager_hdr(1, 2, PacketType::Data as u8);
    packet
}

fn seq_of(packet: &ZCPacket) -> u32 {
    u32::from_be_bytes(packet.payload()[..4].try_into().unwrap())
}

#[test]
fn reorder_delivers_in_order_and_gives_up_gaps() {
    let mut reorder = Reorder::default();
    let start = Instant::now();
    let mut out = Vec::new();
    reorder.push(0, data(0), start, &mut out);
    reorder.push(2, data(2), start, &mut out);
    reorder.push(3, data(3), start, &mut out);
    assert_eq!(out.iter().map(seq_of).collect::<Vec<_>>(), vec![0]);
    reorder.push(1, data(1), start + Duration::from_millis(5), &mut out);
    assert_eq!(out.iter().map(seq_of).collect::<Vec<_>>(), vec![0, 1, 2, 3]);
    assert_eq!(reorder.stats.reordered, 1);

    // Packet 4 never arrives: 5 waits for the hold, then goes.
    out.clear();
    reorder.push(5, data(5), start + Duration::from_millis(10), &mut out);
    assert!(out.is_empty());
    let deadline = reorder.deadline().unwrap();
    reorder.expire(deadline - Duration::from_millis(1), &mut out);
    assert!(out.is_empty());
    reorder.expire(deadline, &mut out);
    assert_eq!(out.iter().map(seq_of).collect::<Vec<_>>(), vec![5]);
    assert_eq!(reorder.stats.gaps_skipped, 1);

    // 4 arrives late: delivered anyway, and the hold grows.
    out.clear();
    let hold = reorder.hold();
    reorder.push(4, data(4), deadline + Duration::from_millis(30), &mut out);
    assert_eq!(out.iter().map(seq_of).collect::<Vec<_>>(), vec![4]);
    assert_eq!(reorder.stats.late, 1);
    assert!(reorder.hold() > hold, "{:?} > {hold:?}", reorder.hold());
}

#[test]
fn reorder_hold_follows_gap_fill_delay() {
    let mut reorder = Reorder::default();
    let mut now = Instant::now();
    let mut out = Vec::new();
    // A fast path delivers odd packets 3 ms before the slow path's even ones.
    for pair in 0..200u32 {
        reorder.push(pair * 2 + 1, data(pair * 2 + 1), now, &mut out);
        now += Duration::from_millis(3);
        reorder.push(pair * 2, data(pair * 2), now, &mut out);
        now += Duration::from_millis(1);
    }
    assert_eq!(out.len(), 400);
    assert!(out.iter().map(seq_of).eq(0..400));
    let hold = reorder.hold();
    assert!(
        hold >= Duration::from_millis(4) && hold < Duration::from_millis(20),
        "{hold:?}"
    );
}

fn two_paths(dest: &mut Destination, now: Instant) {
    dest.update_paths(
        vec![
            PathInfo {
                key: PathKey::Gateway(10),
                rtt_hint: Some(Duration::from_millis(20)),
                label: "a".into(),
            },
            PathInfo {
                key: PathKey::Gateway(11),
                rtt_hint: Some(Duration::from_millis(60)),
                label: "b".into(),
            },
        ],
        now,
    );
}

#[test]
fn flow_level_keeps_flows_on_one_path_and_spreads_new_ones() {
    let mut dest = Destination::default();
    let mut now = Instant::now();
    two_paths(&mut dest, now);
    let mut counts: std::collections::HashMap<u64, std::collections::HashMap<PathKey, u32>> =
        Default::default();
    for _ in 0..50 {
        for flow in 0..8u64 {
            let flow_hash = crate::packet::FlowHash::from_raw(flow + 1);
            let assignment = dest.assign(1000, Some(flow_hash), false, now).unwrap();
            assert_eq!(assignment.trailer.flags, 0);
            *counts
                .entry(flow)
                .or_default()
                .entry(assignment.key)
                .or_default() += 1;
        }
        now += Duration::from_millis(10);
    }
    // Each flow stays on its path, apart from the first probes.
    let homes: Vec<PathKey> = counts
        .values()
        .map(|paths| {
            let (home, packets) = paths.iter().max_by_key(|(_, packets)| **packets).unwrap();
            assert!(*packets >= 48, "{paths:?}");
            *home
        })
        .collect();
    let distinct: std::collections::HashSet<_> = homes.iter().collect();
    assert_eq!(distinct.len(), 2, "both paths get flows: {counts:?}");
}

#[test]
fn reorder_follows_a_restarted_sender() {
    let mut reorder = Reorder::default();
    let now = Instant::now();
    let mut out = Vec::new();
    for seq in 0..100_000u32 {
        reorder.push(seq, data(seq), now, &mut out);
    }
    out.clear();
    // The sender restarted: its stream begins at zero again.
    for seq in [1u32, 0, 2] {
        reorder.push(seq, data(seq), now, &mut out);
    }
    assert_eq!(out.iter().map(seq_of).collect::<Vec<_>>(), vec![0, 1, 2]);
    assert_eq!(reorder.stats.late, 0);
}

/// A path with a bottleneck: packets queue at `rate` bytes per second up to
/// `queue` of delay and are dropped beyond it, then take `delay` to arrive.
struct SimPath {
    rate: f64,
    delay: Duration,
    queue: Duration,
    busy_until: Instant,
}

impl SimPath {
    fn new(rate_mbit: f64, delay_ms: u64, now: Instant) -> Self {
        Self {
            rate: rate_mbit * 1e6 / 8.0,
            delay: Duration::from_millis(delay_ms),
            queue: Duration::from_millis(50),
            busy_until: now,
        }
    }

    /// When a packet sent now arrives, or `None` if the queue drops it.
    fn send(&mut self, len: usize, now: Instant) -> Option<Instant> {
        let start = self.busy_until.max(now);
        if start.saturating_duration_since(now) > self.queue {
            return None;
        }
        self.busy_until = start + Duration::from_secs_f64(len as f64 / self.rate);
        Some(self.busy_until + self.delay)
    }
}

struct SimResult {
    delivered_bytes: u64,
    /// Deliveries below an earlier delivered sequence number, in the
    /// measured half.
    out_of_order: u64,
    per_path_bytes: Vec<u64>,
    max_hold: Duration,
    final_hold: Duration,
}

/// Offers `offered_mbit` of 1200-byte packets for `seconds` over paths of
/// (rate Mbit/s, one-way delay ms), with feedback on a fixed 20 ms path,
/// and measures what arrived in the last half.
fn simulate(paths: &[(f64, u64)], offered_mbit: f64, seconds: u64, ordered: bool) -> SimResult {
    simulate_flows(paths, offered_mbit, seconds, ordered, 1)
}

/// Like [`simulate`], with the packets taken round-robin from `flows` flows.
fn simulate_flows(
    paths: &[(f64, u64)],
    offered_mbit: f64,
    seconds: u64,
    ordered: bool,
    flows: u32,
) -> SimResult {
    use std::collections::BTreeMap;

    use super::receiver::Source;
    use super::wire::{add_trailer, take_trailer};

    const LEN: usize = 1200;
    let start = Instant::now();
    let mut now = start;
    let mut dest = Destination::default();
    dest.update_paths(
        paths
            .iter()
            .enumerate()
            .map(|(index, _)| PathInfo {
                key: PathKey::Gateway(index as u32 + 1),
                rtt_hint: None,
                label: String::new(),
            })
            .collect(),
        now,
    );
    let mut sims: Vec<SimPath> = paths
        .iter()
        .map(|&(rate, delay)| SimPath::new(rate, delay, now))
        .collect();
    let mut source = Source::new(now);
    // Arrivals at the receiver and feedback arrivals at the sender, by time.
    let mut arrivals: BTreeMap<(Instant, u64), (ZCPacket, usize)> = BTreeMap::new();
    let mut feedback: BTreeMap<(Instant, u64), (u64, Vec<super::wire::PathFeedback>)> =
        BTreeMap::new();
    let mut event = 0u64;
    let interval = Duration::from_secs_f64(LEN as f64 / (offered_mbit * 1e6 / 8.0));
    let mut next_send = now;
    let end = start + Duration::from_secs(seconds);
    let measure_from = start + Duration::from_secs(seconds / 2);
    let mut delivered = Vec::new();
    let mut result = SimResult {
        delivered_bytes: 0,
        out_of_order: 0,
        per_path_bytes: vec![0; paths.len()],
        max_hold: Duration::ZERO,
        final_hold: Duration::ZERO,
    };
    let mut sent_seq = 0u32;
    let mut last_delivered: Option<u32> = None;
    let tick = Duration::from_micros(250);
    while now < end {
        while next_send <= now {
            let mut packet = data(sent_seq);
            sent_seq += 1;
            let flow = crate::packet::FlowHash::from_raw(u64::from(sent_seq % flows) + 1);
            let assignment = dest.assign(LEN, Some(flow), ordered, now).unwrap();
            let mut trailer = assignment.trailer;
            trailer.inner_type = PacketType::Data as u8;
            add_trailer(&mut packet, &trailer);
            let PathKey::Gateway(index) = assignment.key else {
                unreachable!()
            };
            let index = index as usize - 1;
            if let Some(at) = sims[index].send(LEN, now) {
                event += 1;
                arrivals.insert((at, event), (packet, index));
            }
            next_send += interval;
            if let Some(probe) = dest.take_probe(now) {
                let mut packet = data(u32::MAX);
                let mut trailer = probe.trailer;
                trailer.inner_type = PacketType::Data as u8;
                add_trailer(&mut packet, &trailer);
                let PathKey::Gateway(index) = probe.key else {
                    unreachable!()
                };
                let index = index as usize - 1;
                if let Some(at) = sims[index].send(LEN, now) {
                    event += 1;
                    arrivals.insert((at, event), (packet, index));
                }
            }
        }
        while let Some(entry) = arrivals.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (mut packet, index) = entry.remove();
            let trailer = take_trailer(&mut packet).unwrap();
            if now >= measure_from {
                result.per_path_bytes[index] += LEN as u64;
            }
            source.on_packet(&trailer, packet, LEN, now, &mut delivered);
        }
        source.reorder.expire(now, &mut delivered);
        if let Some((sequence, entries)) = source.take_feedback(now) {
            event += 1;
            feedback.insert(
                (now + Duration::from_millis(20), event),
                (sequence, entries),
            );
        }
        while let Some(entry) = feedback.first_entry() {
            if entry.key().0 > now {
                break;
            }
            let (sequence, entries) = entry.remove();
            dest.on_feedback(sequence, &entries, now);
        }
        for packet in delivered.drain(..) {
            let seq = seq_of(&packet);
            if ordered && now >= measure_from && last_delivered.is_some_and(|last| seq < last) {
                result.out_of_order += 1;
            }
            last_delivered = Some(last_delivered.map_or(seq, |last| last.max(seq)));
            if now >= measure_from {
                result.delivered_bytes += LEN as u64;
            }
        }
        result.max_hold = result.max_hold.max(source.reorder.hold());
        now += tick;
    }
    result.final_hold = source.reorder.hold();
    result
}

fn mbit(bytes: u64, seconds: f64) -> f64 {
    bytes as f64 * 8.0 / seconds / 1e6
}

#[test]
fn packet_level_adds_up_paths_of_different_rate_and_delay() {
    // The picture's three paths: 50 Mbit/s IPv6, 20 Mbit/s IPv4 and a
    // 100 Mbit/s relay with more delay.
    let paths = [(50.0, 10), (20.0, 15), (100.0, 35)];
    let result = simulate(&paths, 250.0, 8, true);
    let total = mbit(result.delivered_bytes, 4.0);
    let shares: Vec<f64> = result
        .per_path_bytes
        .iter()
        .map(|bytes| mbit(*bytes, 4.0))
        .collect();
    eprintln!(
        "aggregate: total {total:.1} Mbit/s, paths {shares:.1?}, max hold {:?}, out of order {}",
        result.max_hold, result.out_of_order
    );
    assert!(total > 150.0, "total {total:.1} Mbit/s, paths {shares:.1?}");
    for (share, (rate, _)) in shares.iter().zip(paths) {
        assert!(*share > rate * 0.75, "paths {shares:.1?}");
    }
    assert!(
        result.max_hold < Duration::from_millis(150),
        "{:?}",
        result.max_hold
    );
}

#[test]
fn packet_level_prefers_the_fast_path_when_it_suffices() {
    // 10 Mbit/s fits the fast path alone; the slow path should carry little,
    // so the receiver rarely waits for it.
    let result = simulate(&[(50.0, 10), (50.0, 80)], 10.0, 6, true);
    let total = mbit(result.delivered_bytes, 3.0);
    assert!(total > 9.0, "{total:.1}");
    let slow = mbit(result.per_path_bytes[1], 3.0);
    eprintln!(
        "fast enough: total {total:.1}, slow {slow:.2} Mbit/s, out of order {}, max hold {:?}, final hold {:?}",
        result.out_of_order, result.max_hold, result.final_hold
    );
    assert!(slow < 1.0, "slow path carried {slow:.2} Mbit/s");
    // Probes keep the idle path measured without carrying data, so nothing
    // arrives out of order once settled.
    assert!(result.out_of_order <= 2, "{}", result.out_of_order);
    // Once the slow path is known, a gap no longer waits for it.
    assert!(
        result.final_hold < Duration::from_millis(60),
        "{:?}",
        result.final_hold
    );
}

#[test]
fn flow_level_spreads_many_flows_over_paths() {
    let paths = [(50.0, 10), (20.0, 15), (100.0, 35)];
    let result = simulate_flows(&paths, 250.0, 6, false, 30);
    let total = mbit(result.delivered_bytes, 3.0);
    let shares: Vec<f64> = result
        .per_path_bytes
        .iter()
        .map(|bytes| mbit(*bytes, 3.0))
        .collect();
    eprintln!("flows: total {total:.1} Mbit/s, paths {shares:.1?}");
    // Flows are placed before the rates are known and then stay, so the
    // split is coarser than per packet, but every path carries its part.
    assert!(total > 130.0, "total {total:.1} Mbit/s, paths {shares:.1?}");
    assert!(shares.iter().all(|share| *share > 10.0), "{shares:.1?}");
}

#[test]
fn probes_carry_no_data_and_a_dead_path_gets_none() {
    use super::receiver::Source;
    use super::wire::{FLAG_PROBE, PathFeedback, Trailer, add_trailer, take_trailer};
    use crate::peers::conn::fec::adaptive::{Report, Timing};

    let mut now = Instant::now();
    let mut dest = Destination::default();
    two_paths(&mut dest, now);
    let feedback = |path_id: u8, highest: u64| PathFeedback {
        path_id,
        report: Report {
            expected: 1,
            received: 1,
            ..Default::default()
        },
        timing: Timing {
            highest,
            ..Default::default()
        },
    };
    // Path 1 answers, path 2 never does: a ping a second for a minute, each
    // of a new flow, so each could go to either path.
    let mut on_dead = 0;
    let mut probes = 0;
    let mut sequence = 0;
    for ping in 0..60u64 {
        let flow = crate::packet::FlowHash::from_raw(ping + 1);
        let assignment = dest.assign(84, Some(flow), false, now).unwrap();
        assert_eq!(assignment.trailer.flags & FLAG_PROBE, 0);
        if assignment.trailer.path_id == 2 {
            on_dead += 1;
        }
        if let Some(probe) = dest.take_probe(now) {
            assert_ne!(probe.trailer.flags & FLAG_PROBE, 0);
            probes += 1;
        }
        now += Duration::from_millis(30);
        sequence += 1;
        dest.on_feedback(sequence, &[feedback(1, ping)], now);
        now += Duration::from_millis(970);
    }
    // The dead path may take pings until it had time to answer; after
    // that, only its probes go to it.
    assert!(on_dead <= 2, "{on_dead} pings went to the dead path");
    assert!(probes > 10, "the dead path is still probed: {probes}");

    // The receiver counts a probe for its path and delivers nothing.
    let mut packet = data(1);
    add_trailer(
        &mut packet,
        &Trailer {
            path_id: 2,
            flags: FLAG_PROBE,
            inner_type: PacketType::Data as u8,
            path_seq: 0,
            stream_seq: 0,
        },
    );
    let trailer = take_trailer(&mut packet).unwrap();
    let mut source = Source::new(now);
    let mut out = Vec::new();
    source.on_packet(&trailer, packet, 64, now, &mut out);
    assert!(out.is_empty());
    assert_eq!(source.path_count(), 1);
}

#[test]
fn a_paused_flow_returns_to_the_fastest_path() {
    use super::wire::PathFeedback;
    use crate::peers::conn::fec::adaptive::Report;

    // Both paths answer: path 1 is the slow one, path 2 the fast one.
    let mut sequence = 0;
    let mut answer = |dest: &mut Destination, now: Instant| {
        sequence += 1;
        let entries: Vec<PathFeedback> = [1, 2]
            .map(|path_id| PathFeedback {
                path_id,
                report: Report {
                    expected: 1,
                    received: 1,
                    ..Default::default()
                },
                // Names no packet sent, so it times no round trip: the
                // paths keep their hints.
                timing: crate::peers::conn::fec::adaptive::Timing {
                    highest: u64::MAX,
                    ..Default::default()
                },
            })
            .to_vec();
        dest.on_feedback(sequence, &entries, now);
    };
    let mut now = Instant::now();
    let mut dest = Destination::default();
    dest.update_paths(
        vec![
            PathInfo {
                key: PathKey::Gateway(10),
                rtt_hint: Some(Duration::from_millis(120)),
                label: "slow".into(),
            },
            PathInfo {
                key: PathKey::Gateway(11),
                rtt_hint: Some(Duration::from_millis(5)),
                label: "fast".into(),
            },
        ],
        now,
    );
    let fast = PathKey::Gateway(11);
    let slow = PathKey::Gateway(10);
    let ping = crate::packet::FlowHash::from_raw(7);

    // A transfer fills the fast path, and a ping starting meanwhile goes to
    // the slow one.
    let bulk = crate::packet::FlowHash::from_raw(1000);
    for packet in 0..2000 {
        let assignment = dest.assign(1200, Some(bulk), false, now).unwrap();
        assert_eq!(assignment.key, fast);
        now += Duration::from_micros(500);
        if packet % 200 == 0 {
            answer(&mut dest, now);
        }
    }
    assert_eq!(dest.assign(84, Some(ping), false, now).unwrap().key, slow);

    // Once the transfer ended, the ping's next echo, a second later, finds
    // the fast path idle and moves back to it.
    for echo in 0..10 {
        now += Duration::from_millis(100);
        answer(&mut dest, now);
        now += Duration::from_millis(900);
        let assignment = dest.assign(84, Some(ping), false, now).unwrap();
        assert_eq!(assignment.key, fast, "echo {echo}");
    }

    // Packets closer together than the slowest round trip stay on the path
    // of the packets before them, so nothing is reordered.
    let burst = crate::packet::FlowHash::from_raw(8);
    let first = dest.assign(1200, Some(burst), false, now).unwrap().key;
    for _ in 0..50 {
        now += Duration::from_millis(50);
        assert_eq!(
            dest.assign(1200, Some(burst), false, now).unwrap().key,
            first
        );
    }
}

#[test]
fn a_paused_flow_ignores_queueing_that_a_transfer_left_in_the_round_trip() {
    use super::wire::PathFeedback;
    use crate::peers::conn::fec::adaptive::{Report, Timing};

    let mut now = Instant::now();
    let mut dest = Destination::default();
    dest.update_paths(
        vec![
            PathInfo {
                key: PathKey::Gateway(10),
                rtt_hint: Some(Duration::from_millis(120)),
                label: "slow".into(),
            },
            PathInfo {
                key: PathKey::Gateway(11),
                rtt_hint: Some(Duration::from_millis(5)),
                label: "fast".into(),
            },
        ],
        now,
    );
    let fast = PathKey::Gateway(11);
    // Reports for both paths; the fast one's names `fast_seq`, so it times
    // a round trip, the slow one's names no packet.
    let mut sequence = 0;
    let mut report = |dest: &mut Destination, fast_seq: u32, now: Instant| {
        sequence += 1;
        let entry = |path_id: u8, highest: u64| PathFeedback {
            path_id,
            report: Report {
                expected: 1,
                received: 1,
                ..Default::default()
            },
            timing: Timing {
                highest,
                ..Default::default()
            },
        };
        dest.on_feedback(
            sequence,
            &[entry(1, u64::MAX), entry(2, u64::from(fast_seq))],
            now,
        );
    };

    // A ping on the idle fast path, answered after 5 ms.
    let ping = crate::packet::FlowHash::from_raw(7);
    let first = dest.assign(84, Some(ping), false, now).unwrap();
    assert_eq!(first.key, fast);
    now += Duration::from_millis(5);
    report(&mut dest, first.trailer.path_seq, now);
    // The ping's load fades before the transfer starts, so the transfer
    // takes the fast path too.
    for _ in 0..10 {
        now += Duration::from_millis(200);
        report(&mut dest, u32::MAX, now);
    }

    // A transfer queues 300 ms along the fast path: each report names a
    // packet sent that long before. It lasts longer than the rate
    // controller keeps its lowest round trip.
    let bulk = crate::packet::FlowHash::from_raw(1000);
    let mut sent = std::collections::VecDeque::new();
    for packet in 0..30_000u32 {
        let assignment = dest.assign(1200, Some(bulk), false, now).unwrap();
        assert_eq!(assignment.key, fast);
        sent.push_back((assignment.trailer.path_seq, now));
        now += Duration::from_micros(500);
        if packet % 100 == 99 {
            while sent.get(1).is_some_and(|(_, at)| {
                now.saturating_duration_since(*at) >= Duration::from_millis(300)
            }) {
                sent.pop_front();
            }
            report(&mut dest, sent[0].0, now);
        }
    }

    // The transfer ended; its queue drained, but the smoothed round trip
    // still shows it. The ping's next echo goes to the fast path anyway.
    now += Duration::from_millis(500);
    let last = sent.back().unwrap().0;
    report(&mut dest, last, now);
    now += Duration::from_millis(500);
    assert_eq!(dest.assign(84, Some(ping), false, now).unwrap().key, fast);
}

#[test]
fn a_paused_flow_leaves_a_path_whose_round_trip_still_shows_a_drained_queue() {
    use super::wire::PathFeedback;
    use crate::peers::conn::fec::adaptive::{Report, Timing};

    let slow = PathInfo {
        key: PathKey::Gateway(10),
        rtt_hint: Some(Duration::from_millis(120)),
        label: "slow".into(),
    };
    let fast = PathInfo {
        key: PathKey::Gateway(11),
        rtt_hint: Some(Duration::from_millis(5)),
        label: "fast".into(),
    };
    let mut now = Instant::now();
    let mut dest = Destination::default();
    dest.update_paths(vec![slow.clone()], now);
    let mut sequence = 0;
    let mut report = |dest: &mut Destination, entries: &[(u8, u64)], now: Instant| {
        sequence += 1;
        let entries: Vec<PathFeedback> = entries
            .iter()
            .map(|&(path_id, highest)| PathFeedback {
                path_id,
                report: Report {
                    expected: 1,
                    received: 1,
                    ..Default::default()
                },
                timing: Timing {
                    highest,
                    ..Default::default()
                },
            })
            .collect();
        dest.on_feedback(sequence, &entries, now);
    };

    // A transfer and a ping share the only path, and the transfer queues
    // 1.5 s on it: its smoothed round trip grows past a second.
    let bulk = crate::packet::FlowHash::from_raw(1000);
    let ping = crate::packet::FlowHash::from_raw(7);
    let mut sent = std::collections::VecDeque::new();
    for packet in 0..8000u32 {
        let assignment = dest.assign(1200, Some(bulk), false, now).unwrap();
        sent.push_back((assignment.trailer.path_seq, now));
        now += Duration::from_micros(500);
        if packet % 100 == 99 {
            while sent.get(1).is_some_and(|(_, at)| {
                now.saturating_duration_since(*at) >= Duration::from_millis(1500)
            }) {
                sent.pop_front();
            }
            report(&mut dest, &[(1, u64::from(sent[0].0))], now);
        }
    }
    assert_eq!(
        dest.assign(84, Some(ping), false, now).unwrap().key,
        slow.key
    );

    // The transfer ended and a fast path came up. The ping's next echo, a
    // second later, takes it, though the slow path's smoothed round trip
    // still shows the queue.
    dest.update_paths(vec![slow.clone(), fast.clone()], now);
    now += Duration::from_millis(500);
    report(&mut dest, &[(1, u64::MAX), (2, u64::MAX)], now);
    now += Duration::from_millis(500);
    assert_eq!(
        dest.assign(84, Some(ping), false, now).unwrap().key,
        fast.key
    );
}
