//! Multipath wire formats.
//!
//! A data packet sent over multipath keeps its peer header and payload and
//! gets a trailer after the payload, before encryption, so the trailer is
//! protected like the payload. Its packet type becomes
//! [`PacketType::MultipathData`]; the trailer records the original type.
//!
//! ```text
//! trailer (12 bytes, after the compressed payload):
//!   [path_id u8][flags u8][inner_type u8][reserved u8]
//!   [path_seq u32 BE][stream_seq u32 BE]
//! ```
//!
//! `path_seq` counts the packets of one path, so the receiver can measure
//! each path's loss and delivery rate. `stream_seq` counts all multipath
//! packets to the destination; with [`FLAG_ORDERED`] the receiver delivers
//! packets in `stream_seq` order.
//!
//! The receiver reports what each path delivered in a
//! [`PacketType::MultipathFeedback`] packet:
//!
//! ```text
//! [version u8 = 1][count u8][reserved u16][sequence u64 BE]
//! count x [path_id u8][reserved 3 bytes]
//!         [expected u32][received u32][random_lost u32][burst_lost u32]
//!         [highest u64][hold_us u32][received_bytes u32][interval_us u32]
//! ```
//!
//! All integers are big-endian.

use crate::{
    packet::{PacketType, ZCPacket},
    peers::conn::fec::adaptive::{Report, Timing},
};

pub(crate) const TRAILER_SIZE: usize = 12;
/// The receiver should deliver packets in `stream_seq` order.
pub(crate) const FLAG_ORDERED: u8 = 0x01;
/// The packet only measures its path: the receiver counts it and drops it.
pub(crate) const FLAG_PROBE: u8 = 0x02;

const FEEDBACK_VERSION: u8 = 1;
const FEEDBACK_HEADER_SIZE: usize = 12;
const FEEDBACK_ENTRY_SIZE: usize = 4 + 16 + 20;
/// Paths per feedback frame; a destination never has more paths than this.
pub(crate) const MAX_FEEDBACK_ENTRIES: usize = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Trailer {
    pub path_id: u8,
    pub flags: u8,
    pub inner_type: u8,
    pub path_seq: u32,
    pub stream_seq: u32,
}

impl Trailer {
    pub fn ordered(&self) -> bool {
        self.flags & FLAG_ORDERED != 0
    }

    pub fn probe(&self) -> bool {
        self.flags & FLAG_PROBE != 0
    }

    fn encode(&self) -> [u8; TRAILER_SIZE] {
        let mut out = [0u8; TRAILER_SIZE];
        out[0] = self.path_id;
        out[1] = self.flags;
        out[2] = self.inner_type;
        out[4..8].copy_from_slice(&self.path_seq.to_be_bytes());
        out[8..12].copy_from_slice(&self.stream_seq.to_be_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Self {
        Self {
            path_id: bytes[0],
            flags: bytes[1],
            inner_type: bytes[2],
            path_seq: u32::from_be_bytes(bytes[4..8].try_into().unwrap()),
            stream_seq: u32::from_be_bytes(bytes[8..12].try_into().unwrap()),
        }
    }
}

fn set_payload_len(packet: &mut ZCPacket) {
    let len = packet.payload_len() as u32;
    if let Some(header) = packet.mut_peer_manager_header() {
        header.len.set(len);
    }
}

/// Appends the trailer and marks the packet as multipath data.
pub(crate) fn add_trailer(packet: &mut ZCPacket, trailer: &Trailer) {
    packet.mut_inner().extend_from_slice(&trailer.encode());
    set_payload_len(packet);
    if let Some(header) = packet.mut_peer_manager_header() {
        header.packet_type = PacketType::MultipathData as u8;
    }
}

/// Removes the trailer of a multipath data packet and restores its type.
/// Returns `None`, leaving the packet unchanged, if it has no valid trailer.
pub(crate) fn take_trailer(packet: &mut ZCPacket) -> Option<Trailer> {
    let header = packet.peer_manager_header()?;
    if header.packet_type != PacketType::MultipathData as u8 || packet.payload_len() < TRAILER_SIZE
    {
        return None;
    }
    let end = packet.buf_len();
    let trailer = Trailer::decode(&packet.mut_inner()[end - TRAILER_SIZE..end]);
    if trailer.inner_type == PacketType::MultipathData as u8
        || trailer.inner_type == PacketType::MultipathFeedback as u8
    {
        return None;
    }
    packet.mut_inner().truncate(end - TRAILER_SIZE);
    set_payload_len(packet);
    packet.mut_peer_manager_header()?.packet_type = trailer.inner_type;
    Some(trailer)
}

/// One path's measurements in a feedback frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PathFeedback {
    pub path_id: u8,
    pub report: Report,
    pub timing: Timing,
}

pub(crate) fn encode_feedback(sequence: u64, entries: &[PathFeedback]) -> Vec<u8> {
    let entries = &entries[..entries.len().min(MAX_FEEDBACK_ENTRIES)];
    let mut out = Vec::with_capacity(FEEDBACK_HEADER_SIZE + entries.len() * FEEDBACK_ENTRY_SIZE);
    out.push(FEEDBACK_VERSION);
    out.push(entries.len() as u8);
    out.extend_from_slice(&[0, 0]);
    out.extend_from_slice(&sequence.to_be_bytes());
    for entry in entries {
        out.push(entry.path_id);
        out.extend_from_slice(&[0, 0, 0]);
        let report = &entry.report;
        for value in [
            report.expected,
            report.received,
            report.random_lost,
            report.burst_lost,
        ] {
            out.extend_from_slice(&value.to_be_bytes());
        }
        let timing = &entry.timing;
        out.extend_from_slice(&timing.highest.to_be_bytes());
        for value in [timing.hold_us, timing.received_bytes, timing.interval_us] {
            out.extend_from_slice(&value.to_be_bytes());
        }
    }
    out
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap())
}

/// Parses a feedback frame. Later versions may append fields to the header
/// or to each entry only by raising the version, so an unknown version is
/// ignored.
pub(crate) fn decode_feedback(payload: &[u8]) -> Option<(u64, Vec<PathFeedback>)> {
    if payload.len() < FEEDBACK_HEADER_SIZE || payload[0] != FEEDBACK_VERSION {
        return None;
    }
    let count = usize::from(payload[1]);
    if count > MAX_FEEDBACK_ENTRIES
        || payload.len() < FEEDBACK_HEADER_SIZE + count * FEEDBACK_ENTRY_SIZE
    {
        return None;
    }
    let sequence = u64_at(payload, 4);
    let entries = (0..count)
        .map(|index| {
            let at = FEEDBACK_HEADER_SIZE + index * FEEDBACK_ENTRY_SIZE;
            PathFeedback {
                path_id: payload[at],
                report: Report {
                    expected: u32_at(payload, at + 4),
                    received: u32_at(payload, at + 8),
                    recovered: 0,
                    random_lost: u32_at(payload, at + 12),
                    burst_lost: u32_at(payload, at + 16),
                },
                timing: Timing {
                    highest: u64_at(payload, at + 20),
                    hold_us: u32_at(payload, at + 28),
                    received_bytes: u32_at(payload, at + 32),
                    interval_us: u32_at(payload, at + 36),
                },
            }
        })
        .collect();
    Some((sequence, entries))
}

/// Extends a 32-bit sequence number to 64 bits, taking the value closest to
/// `reference`, the highest extended value seen so far.
pub(crate) fn extend_seq(reference: Option<u64>, seq: u32) -> u64 {
    let Some(reference) = reference else {
        return u64::from(seq);
    };
    let base = reference & !0xffff_ffff;
    let candidate = base | u64::from(seq);
    let half = 1u64 << 31;
    if candidate + half < reference {
        candidate + (1 << 32)
    } else if candidate > reference + half && candidate >= 1 << 32 {
        candidate - (1 << 32)
    } else {
        candidate
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data_packet(payload: &[u8]) -> ZCPacket {
        let mut packet = ZCPacket::new_with_payload(payload);
        packet.fill_peer_manager_hdr(1, 2, PacketType::Data as u8);
        packet
    }

    #[test]
    fn trailer_roundtrip_restores_the_packet() {
        let mut packet = data_packet(b"hello multipath");
        let original = packet.payload().to_vec();
        let trailer = Trailer {
            path_id: 3,
            flags: FLAG_ORDERED,
            inner_type: PacketType::Data as u8,
            path_seq: 0xfedc_ba98,
            stream_seq: 7,
        };
        add_trailer(&mut packet, &trailer);
        let header = packet.peer_manager_header().unwrap();
        assert_eq!(header.packet_type, PacketType::MultipathData as u8);
        assert_eq!(header.len.get() as usize, original.len() + TRAILER_SIZE);

        assert_eq!(take_trailer(&mut packet), Some(trailer));
        let header = packet.peer_manager_header().unwrap();
        assert_eq!(header.packet_type, PacketType::Data as u8);
        assert_eq!(header.len.get() as usize, original.len());
        assert_eq!(packet.payload(), &original[..]);
    }

    #[test]
    fn take_trailer_rejects_other_packets() {
        let mut packet = data_packet(b"plain");
        assert_eq!(take_trailer(&mut packet), None);
        assert_eq!(packet.payload(), b"plain");

        let mut short = data_packet(b"short");
        short.mut_peer_manager_header().unwrap().packet_type = PacketType::MultipathData as u8;
        assert_eq!(take_trailer(&mut short), None);

        let mut nested = data_packet(b"nested");
        add_trailer(
            &mut nested,
            &Trailer {
                inner_type: PacketType::MultipathData as u8,
                ..Default::default()
            },
        );
        assert_eq!(take_trailer(&mut nested), None);
    }

    #[test]
    fn feedback_roundtrip() {
        let entries = vec![
            PathFeedback {
                path_id: 1,
                report: Report {
                    expected: 100,
                    received: 97,
                    recovered: 0,
                    random_lost: 2,
                    burst_lost: 1,
                },
                timing: Timing {
                    highest: 1 << 40,
                    hold_us: 1234,
                    received_bytes: 140_000,
                    interval_us: 200_000,
                },
            },
            PathFeedback {
                path_id: 9,
                ..Default::default()
            },
        ];
        let frame = encode_feedback(42, &entries);
        assert_eq!(decode_feedback(&frame), Some((42, entries)));
        assert_eq!(decode_feedback(&frame[..frame.len() - 1]), None);

        let mut future = frame.clone();
        future[0] = 2;
        assert_eq!(decode_feedback(&future), None);
    }

    #[test]
    fn sequence_extension_follows_wraparound() {
        assert_eq!(extend_seq(None, 5), 5);
        assert_eq!(extend_seq(Some(10), 12), 12);
        assert_eq!(extend_seq(Some(10), 8), 8);
        assert_eq!(extend_seq(Some(0xffff_fff0), 3), 0x1_0000_0003);
        assert_eq!(extend_seq(Some(0x1_0000_0003), 0xffff_fff0), 0xffff_fff0);
        assert_eq!(extend_seq(Some(0x5_0000_0010), 0x20), 0x5_0000_0020);
    }
}
