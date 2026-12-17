# Multipath transmission

Multipath sends the data for one peer over several paths at the same time:
each of the peer's own connections, peers that forward to it, and the
public server this node joined. Enable it with `--enable-multipath`, or in
TOML:

```toml
[flags]
enable_multipath = true
# Optional: split single packets across paths and restore their order.
multipath_packet_level = true
# Optional: let relay peers and public servers carry part of the data.
enable_multipath_relay = true
```

Multipath is disabled by default. Only the sender's settings matter. Every
node that has this change can receive multipath data and advertises that in
the `multipath_v1` peer feature flag. A sender uses multipath for a
destination only when that destination advertises the flag and at least two
paths to it exist. Traffic to any other destination uses the ordinary path.

Bandwidth only adds up when the paths do not share a bottleneck. Two
connections over the same uplink compete for that uplink. Splitting traffic
across them gives no more throughput than one connection, only extra
reordering.

## Paths

The sender looks up the paths for a destination once a second while it
sends data to it:

| Path | What it is | When |
| --- | --- | --- |
| Connection | One open connection to the destination | Always |
| Relay peer | A directly connected peer whose route information says it is connected to the destination | With `enable_multipath_relay`; at most two, lowest latency first |
| Public server | The public server, when the destination is also its client | With `enable_multipath_relay` |

Relay paths are skipped under `p2p_only`. Relay peers that set
`disable_relay_data`, and credential peers, are also skipped.

### More direct connections

A node normally keeps a single direct connection to a peer. With multipath
enabled, the direct connector also adds the connections a multipath-capable
peer still lacks:

- one over IPv6, if no connection uses IPv6;
- over IPv4, one from each local interface that no connection uses yet.

The socket layer binds each IPv4 connection to the interface that owns its
source address. The two nodes therefore get one path for each network they
can reach each other over, such as a second uplink.

There are at most four connections per peer, counting connections in both
directions. Missing connections are tried again at most once a minute.
These extra connections use the ordinary listeners and handshake.

Hole punching works beside this. Without multipath, the UDP and TCP hole
punchers skip a peer once it has any direct connection. With multipath on
both ends they skip it only once it has an IPv4 connection, because hole
punching only makes IPv4 connections. A peer reached over IPv6 is therefore
still punched over IPv4 when that side is behind NAT, and the punched
connection becomes a path of its own. The reverse also holds: when the IPv4
connection came first from hole punching, the direct connector still adds
the IPv6 one. A connection whose remote address cannot be read counts as
IPv4, so punching does not repeat for it.

## Wire format

A data packet sent over multipath keeps its peer header and payload. A
12-byte trailer is appended after compression and before encryption, so the
trailer is encrypted and authenticated like the payload. The packet type
changes to `MultipathData` (22), and the trailer records the original type.

```text
[path_id u8][flags u8][inner_type u8][reserved u8]
[path_seq u32][stream_seq u32]
```

- `path_seq` numbers the packets of one path. The receiver uses it to
  measure each path's loss and delivery rate.
- `stream_seq` numbers the ordered packets for the destination. With flag
  `0x01`, the receiver delivers packets in `stream_seq` order.

The receiver reports each path's deliveries in a `MultipathFeedback` (23)
packet:

```text
[version u8 = 1][count u8][reserved u16][sequence u64]
count x [path_id u8][reserved 3 bytes]
        [expected u32][received u32][random_lost u32][burst_lost u32]
        [highest u64][hold_us u32][received_bytes u32][interval_us u32]
```

These are the loss counts and timing of the UDP FEC loss report (see
[the FEC design](udp-fec-design.md#pacing)), per path. Feedback travels like
any other control packet to the sender. A path's report is due 200 ms after
the first packet of its interval.

Relay nodes forward both packet types like any other packet. A relay with
this change counts `MultipathData` as data, so relay data limits and
`disable_relay_data` apply to it. An older relay counts it as control
traffic.

## Sender

Each path runs the rate controller that paces UDP FEC connections. The
controller is fed by that path's reports, and gives the path's delivery
rate and round-trip time. Path round-trip times start from the
connection's ping latency, or twice the first hop's latency for a relay
peer, until reports measure them. A path with no measured rate is assumed
to carry 8 Mbit/s.

The scheduler keeps a virtual queue for each path. Each queue drains at the
path's measured rate, or faster while the controller probes for more. The
queue never drains slower than the measured rate.

- **Flow level** (default). A new flow goes to the path whose recent load
  is lowest relative to its rate. The flow stays on that path until it has
  been idle for two minutes or the path disappears. A single flow therefore
  never gets reordered, but also never uses more than one path.
- **Packet level** (`multipath_packet_level`). Each packet goes to the path
  where it would arrive first: the path's queued time, plus the packet's
  time at the path's rate, plus half the round-trip time. A faster path
  takes packets until its queue makes a slower path arrive first. Paths
  therefore fill in proportion to their rates, and their arrival times stay
  close together.

A path with no recent reports, or one that sent packets and got no report
for three seconds, gets one packet every 500 ms as a probe. Probes carry no
ordering, so a slow probe never holds up the ordered stream. Intervals in
which a path carried only probes do not count as rate samples, so a few
probe packets cannot set a low rate for the path.

A path that fails to accept a packet, for example because its connection
closed, is removed until the next lookup. A full send queue is not treated
as a failure.

## Receiver

The receiver keeps a loss meter for each path of each source, and reports
from it.

Ordered packets wait in a reorder buffer until every earlier packet has
arrived, or until a hold time passes. If the hold time passes first, the
missing packets are given up. A packet that arrives after it was given up
is still delivered, out of order.

The hold time is 1.5 times how late recent gaps were filled, plus 1 ms. It
stays between 2 ms and 300 ms, and starts at 40 ms.

- The hold grows at once when a gap fills late, or when a packet arrives
  after it was given up.
- The hold halves every two seconds without such events. A single slow gap
  therefore does not keep the hold long.

The buffer holds at most 4096 packets. Beyond that, it gives up the oldest
gap.

When the first packet from a sender is not number 0, the receiver joined a
running stream and waits one hold for earlier packets. A packet number far
below the expected one means the sender restarted. The receiver then
delivers what it holds and starts over.

## Secure mode

Direct and relay paths share the peer's end-to-end session, so the session's
replay window sees the packets of all paths. The window covers 4096
sequence numbers, so packets can arrive up to 4096 positions apart across
paths without being taken for replays. This is a receive-side change and is
compatible with older peers.

## Observation

`easytier-cli peer multipath` shows two tables. The first lists, for each
peer this node sends to, each path with its measured bandwidth, round-trip
time, and packets, bytes and probes sent. The second lists, for each peer
this node receives from, the reorder buffer's state and counters. Add
`-o json` for the raw values. The same data is available over the
`PeerManageRpc.GetMultipathStats` RPC.

`PeerManagerCore::multipath_stats` reports, for each destination, its paths
and each path's measured bandwidth, round-trip time, packets, bytes, probes
and liveness. For each source, it reports the packets received, the
packets waiting in the reorder buffer, the current hold time, and the
reorder counters.

## Validation

`peers/multipath/tests.rs` closes the loop in simulated time. The paths are
bottleneck queues with a rate, a 50 ms queue limit and a one-way delay.
Feedback takes 20 ms.

| Scenario | Result |
| --- | --- |
| Packet level, 250 Mbit/s offered, paths of 50, 20 and 100 Mbit/s with 10, 15 and 35 ms delay | 170.6 Mbit/s delivered (50.0 + 20.0 + 100.0); hold at most 103 ms; no reordering in the second half |
| Packet level, 10 Mbit/s offered, 50 Mbit/s paths with 10 and 80 ms delay | The slow path carries only probes (0.02 Mbit/s); final hold 20 ms |
| Flow level, 30 flows, 250 Mbit/s offered, same three paths | 153.3 Mbit/s delivered (50.0 + 20.0 + 83.3) |

The flow-level result is lower than the packet-level result because flows
are placed before any path is measured and then stay where they are.

`multipath_spreads_data_over_direct_and_relay_paths` in the three-node
tests runs real instances, in both modes. It checks that data to a peer
uses both a direct connection and the relay through the third node, and
that ping and TCP still work.

## Limitations

- Only `Data` packets use multipath. KCP and QUIC proxy packets, broadcast
  and control traffic use the ordinary path.
- Paths that share a bottleneck do not add up.
- Packet level adds delay of up to the hold time whenever a packet is lost
  and never arrives. TCP inside the tunnel may also treat the reordering
  that remains as loss.
- Extra IPv4 connections from each local interface are only made to
  listeners the peer can be reached on directly. Hole punching adds at most
  one IPv4 connection, from the interface the operating system routes
  through, and there is no hole punching over IPv6.
