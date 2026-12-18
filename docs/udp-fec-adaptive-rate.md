# Adaptive UDP FEC repair rate and pacing

This document describes two opt-in extensions of UDP FEC: an adaptive repair
rate and pacing. It builds on [the basic UDP FEC design](udp-fec-design.md),
which it does not change. Read that first for the coding window, batches and
wire format that both extensions use.

- **Adaptive repair rate.** Basic FEC always sends one repair for every five
  sources, 20% extra packets, whatever the path loses. With the adaptive
  rate, each receiver measures the loss of the direction it receives and
  reports it. Each sender then sends as many repairs as that loss needs:
  none on a clean path, up to 60% on a lossy one.
- **Pacing.** Without pacing, a sender passes packets to the socket as fast
  as they come, in bursts. A policer or a shallow queue on the path drops
  what arrives above its rate. With pacing, the sender estimates the rate
  the path delivers from the same reports and spaces its packets at that
  rate. Excess traffic then waits in the sender's own queue, where the
  inner traffic's congestion control sees it, instead of being lost on the
  path.

Both only work on connections that use FEC, and both are disabled by
default.

## Quick start

On the command line:

```sh
easytier-core --enable-udp-fec --enable-udp-fec-adaptive --enable-udp-pacing ...
```

Or in TOML:

```toml
[flags]
enable_udp_fec = true
# Size the repair rate from the loss the peer measures.
enable_udp_fec_adaptive = true
# Space packets at the rate the path delivers.
enable_udp_pacing = true
```

The two extensions are independent. Either can be enabled without the
other. Like basic FEC, the flags apply to connections made after they
change.

## Negotiation and compatibility

Each extension is negotiated per connection through the handshake's feature
list, in the same way as FEC itself:

| Extension | Feature every supporting node advertises | Feature added by the flag |
| --- | --- | --- |
| FEC | `udp-fec-v1` | `udp-fec-enabled` |
| Adaptive repair rate | `udp-fec-adaptive-v1` | `udp-fec-adaptive-enabled` |
| Pacing | `udp-pacing-v1` | `udp-pacing-enabled` |

An extension is active on a connection when all of these hold:

1. FEC is active on the connection.
2. Both ends advertise the extension's support feature.
3. At least one end advertises the extension's flag feature.

So one end enabling an extension is enough, and it then applies to both
directions. The combinations work out as follows:

| This node | Peer | Result |
| --- | --- | --- |
| Flag on | Supports it, flag off | Active in both directions |
| Flag on | Flag on | Active in both directions |
| Flag off | Supports it, flag off | Basic FEC |
| Flag on | Older version without the extension | Basic FEC |
| Flag on, FEC off | Supports it, FEC off | No FEC, so neither extension |

When an extension is not active, nothing about the connection differs from
basic FEC. In particular, no feedback frames are sent, so older peers never
receive a frame type they do not know.

The extensions apply only to native UDP connections. TCP, QUIC, WireGuard and
the other transports never use FEC, so neither extension affects them.

## Feedback frames

Both extensions are driven by the same receiver reports. While either
extension is active, each end measures the direction it receives and reports
on it in feedback frames. A report is due 200 ms after the first source that
arrived since the previous report, so a steady stream gets a report every
200 ms. When nothing arrives, no reports are sent.

### Wire format

A feedback frame uses the discriminator value `0xc0` at byte eight. Basic FEC
reserves the `11` high bits of that byte, and this extension takes the exact
value `0xc0`. Other `11` values stay invalid. All fields are little-endian:

| Offset | Field | Type | Meaning |
| --- | --- | --- | --- |
| 0 | `report_id` | u64 | Increases with every report from this end |
| 8 | discriminator | u8 | `0xc0` |
| 9 | reserved | u8 | Zero |
| 10 | `expected` | u32 | Sources the receiver expected in the interval |
| 14 | `received` | u32 | Sources that arrived |
| 18 | `recovered` | u32 | Sources restored from repairs |
| 22 | `random_lost` | u32 | Sources lost in runs of up to three |
| 26 | `burst_lost` | u32 | Sources lost in longer runs |
| 30 | `highest_source_id` | u64 | Highest source ID received so far (timing, optional) |
| 38 | `hold_us` | u32 | How long ago that source arrived, in microseconds |
| 42 | `received_bytes` | u32 | Bytes received on the connection over the interval |
| 46 | `interval_us` | u32 | Length of the interval, in microseconds |

The first 30 bytes form a plain loss report. The last four fields, the timing
block, are what pacing needs. This implementation always sends them, and a
sender that does not pace ignores them. A frame cut off inside the timing
block is read as a plain loss report. An interval normally runs from the
previous report. The first interval after a pause runs from its first
source instead, and its `received_bytes` is zero, because the bytes before
that source belong to no interval.

The writer sends a feedback frame like a repair: outside the coding window,
never itself protected or counted as a source. Like repairs, feedback frames
are made inside the FEC adapter, below the connection's filters, so they are
not encrypted. They carry only counters and timing, no traffic data.

### Loss measurement

Source IDs on a FEC connection are consecutive, so the receiver can count
what is missing:

- When the highest delivered source ID jumps, the IDs in between count as
  lost.
- A run of up to three missing sources counts as **random** loss. A longer
  run counts as **burst** loss.
- A source that arrives late, after a later one, is taken back from the
  loss counted for its gap.
- A source restored from repairs still counts as lost. The report describes
  the path, not what FEC made of it.

## Adaptive repair rate

### Repair schedule

Basic FEC sends `ceil(new_sources / 5)` repairs per batch of up to ten
sources, one after each five sources. The adaptive rate generalises this to
`k` repairs per full batch of ten:

- A batch of `n` new sources gets `ceil(n * k / 10)` repairs in total.
- Repair `r` is sent as soon as `r * 10 / k` sources have been accepted,
  without waiting for the batch to fill.
- At the batch deadline, the remaining rounded-up allowance is sent.

Basic FEC is the case `k = 2`. The adaptive rate starts there, at `k = 2`,
and moves `k` between 0 and 6.

### Choosing the rate

The sender keeps decayed totals of the reports it receives. A new report is
weighted against the history by 0.5 when random loss rises and by 0.8 when it
falls, so the totals follow rising loss faster than falling loss. From these
totals it takes the random loss rate `p`.

It then chooses the smallest `k` for which a full batch of `10 + k` packets,
each lost independently with probability `p`, loses more than `k` packets
with a probability of at most 0.1%. That is the chance that a batch cannot
be fully recovered.

| Random loss | Repairs per batch (`k`) | Extra packets |
| --- | --- | --- |
| below 0.02% | 0 | 0% |
| 0.02% to 0.43% | 1 | 10% |
| 0.44% to 1.72% | 2 | 20% |
| 1.73% to 3.67% | 3 | 30% |
| 3.68% to 6.02% | 4 | 40% |
| 6.03% to 8.56% | 5 | 50% |
| 8.57% and above | 6 | 60% |

Above about 8.6% loss, the cap of six holds the rate at 60%, and the 0.1%
target is no longer met.

### How the rate changes

- **Up at once.** A higher `k` applies to the next repair decision.
- **Down slowly.** A lower `k` applies only after five reports in a row
  asked for less, and then by one step at a time. A short quiet period does
  not remove protection.
- **Back to the default.** Without a report for two seconds, because the
  peer or the traffic stopped, the sender returns to `k = 2`.
- **Stale reports.** A report whose ID is not above the last accepted one is
  ignored. Reordered or repeated reports therefore cannot move the rate
  back.

### Burst loss

Burst loss does not raise the rate. Long runs of loss are typical of a queue
that overflows. In the measurements recorded in the basic design, congestion
dropped 59 sources in a row. Repairs cannot recover a run longer than the
coding window, and adding them would put more load on the queue that is
dropping packets. Burst loss is still reported in the statistics.

The adaptive repair rate is not congestion control. It neither paces nor
lowers the source rate. Pacing does that.

## Pacing

### When it helps

Many paths limit UDP with a policer or a shallow queue, for example an ISP's
UDP rate limit. A policer passes traffic up to its rate and drops the rest,
often in bursts. TCP inside the tunnel then sees heavy, bursty loss and
backs off far below the rate the path could carry. FEC cannot repair runs of
loss that long.

Pacing keeps the sender at about the rate the path delivers and spaces its
packets evenly. Traffic above that rate queues in this end's send queue, and
the inner traffic's own congestion control reacts to the delay instead of to
loss.

Pacing applies to both directions of a connection. When it is active, both
ends send reports whether or not the adaptive repair rate is also active.

### Estimating the path

The sender records when it sent each recent source, for up to five seconds
and 8192 sources. From each report it takes two samples:

- **Round-trip time.** The time since the report's `highest_source_id` was
  sent, minus `hold_us`, the time the report waited at the receiver.
- **Delivery rate.** `received_bytes` over `interval_us`.

The **bandwidth estimate** is the highest delivery rate among the last ten
reports, about two seconds of reports. The **round-trip baseline** is the
lowest round-trip sample of the last ten seconds.

A rate sample below the estimate counts only if the writer held packets back
for the pacer during that interval. Otherwise the sender had less to send,
which says nothing about the path's capacity.

### Gain cycle

The writer sends at a gain times the bandwidth estimate. The gain moves
through three phases:

1. **Startup**: gain 2. Startup ends when the estimate has grown by less than
   25% over three reports, when loss exceeds 5%, or when the round trip
   grows.
2. **Drain**: gain 0.75 for one report, to empty the queue startup built.
3. **Steady cycle** of eight reports: 1.25 for one report to probe for more,
   0.75 for one report to drain what the probe queued, then 1.0 for six.

### Reacting to limits

A policer delivers its rate however much is sent to it, so the estimate
follows the policer's rate without having to interpret loss. Loss and delay
change the estimate only in these cases:

- **Probe loss.** When a probe loses more than ordinary sending does, by two
  percentage points or half the ordinary loss, whichever is more, the probe
  found the limit. Constant random loss therefore never lowers the rate.
- **Standing queue.** When the round trip stays above the baseline by a
  quarter of the baseline, and by at least 5 ms, for two reports while the
  writer was holding packets back, a queue is standing on the path. The
  estimate drops to the current delivery rate and the writer drains for one
  report.
- **More room.** When a probe delivers 20% above the estimate, the estimate
  had been limited by demand, and startup begins again.

Each cut of the estimate counts as a congestion event in the statistics.

### Sending

Every packet from the connection's send queue, data and control alike, waits
for its turn. Feedback frames and repairs go out without waiting but count
against the rate, so the packets after them wait for their share.

The pacer allows small bursts: it lets up to 2 ms of sending accumulate as
credit, more if its timer woke late, up to 20 ms, and always at least two
full packets. While the writer waits, packets queue in the connection's send
queue, whose usual limits and expiry apply.

The pacing rate never goes below 256 kbit/s. Without a report for two
seconds, the estimate is discarded and the connection sends unpaced until
reports resume. A connection also sends unpaced until its first delivery
rate sample.

## Observation

Each connection's FEC statistics, the `fec` field of the connection
information, carry these fields in addition to basic FEC's counters. They
are visible in the raw output of `easytier-cli -v peer list`, and through
the peer RPC:

| Field | Meaning |
| --- | --- |
| `adaptive` | The adaptive repair rate is active on this connection |
| `redundancy_percent` | Repairs currently sent per hundred sources |
| `peer_random_loss_permille` | Random loss the peer reports for what this end sends, per thousand sources |
| `peer_burst_loss_permille` | Burst loss the peer reports, per thousand sources |
| `loss_reports_rx` | Feedback frames received |
| `loss_reports_tx` | Feedback frames sent |
| `pacing` | Pacing is active on this connection |
| `pacing_rate_bps` | The rate this end paces at now, in bit/s; zero while unpaced |
| `bandwidth_estimate_bps` | The delivery rate the peer's reports show, in bit/s |
| `rtt_us` | Smoothed round-trip time, in microseconds |
| `min_rtt_us` | Round-trip baseline, in microseconds |
| `pacing_congestion_events` | How often loss or delay cut the estimate back |

Basic FEC's network-wide counters, such as `udp_fec_repair_packets_tx`,
also reflect the adaptive rate: a clean path sends no repairs, so that
counter stops growing.

### Reading the numbers

- `redundancy_percent` of 0 with `peer_random_loss_permille` of 0: the
  path is clean and FEC costs nothing beyond its framing.
- High `peer_burst_loss_permille` with low random loss: the loss comes from
  a queue or policer, not from noise. Repairs will not help; pacing may.
- `pacing_rate_bps` close to `bandwidth_estimate_bps`, with
  `pacing_congestion_events` rising slowly: pacing has found a limit on the
  path and keeps to it.
- `rtt_us` well above `min_rtt_us`: a queue is building somewhere on the
  path.

## When to enable

| Situation | Suggestion |
| --- | --- |
| Clean wired path | Neither is needed. With FEC on anyway, the adaptive rate removes its 20% overhead |
| Wireless or long-haul path with scattered loss | Adaptive repair rate |
| ISP or carrier that throttles UDP, bursty loss under load | Pacing |
| Both kinds of loss | Both |
| Relay server carrying many users' traffic | Neither on the server itself; one end of each connection enabling an extension is enough |

## Validation

Unit tests in `peers/conn/fec/adaptive.rs` cover the repair table, the loss
meter's random and burst runs, late sources, report timing, and the rate
controller's rising, falling, timeout and stale-report behaviour.

Unit tests in `peers/conn/fec/pacing.rs` cover the estimator: no pacing
before the first sample, finding and keeping a policed rate, ignoring
constant random loss, keeping the estimate when demand drops, draining a
standing queue, excluding report wait time from the round trip, stopping
when reports stop, and the pacer's spacing and burst credit.

`peers/conn/fec/tests.rs` runs real FEC connections over simulated tunnels:

- `adaptive_fec_needs_support_on_both_ends_and_one_request` and
  `pacing_needs_support_on_both_ends_and_one_request` check negotiation.
- `adaptive_fec_stops_sending_repairs_on_a_clean_path` checks that a clean
  path ends up with no repairs.
- `adaptive_fec_raises_repairs_for_random_loss_and_recovers_it` checks that
  random loss raises the rate and the lost data is restored.
- `adaptive_fec_does_not_answer_long_loss_runs_with_more_repairs` checks
  that burst loss leaves the rate alone.
- `pacing_keeps_a_burst_sender_under_a_policer` sends bursts through a
  token-bucket policer and checks that pacing keeps loss far below the
  unpaced run.

## Limitations

- Both extensions only work on native UDP connections with FEC active.
- The adaptive rate treats loss in runs of up to three as random. Loss
  patterns that mix short and long runs are split by that rule only.
- Above about 8.6% random loss, six repairs per batch cannot meet the 0.1%
  target, and some batches stay unrecoverable.
- Pacing estimates the path from reports every 200 ms, so it follows changes
  in the path's rate within a few hundred milliseconds, not faster.
- Pacing controls one connection. Several connections over the same
  bottleneck each pace on their own and share the bottleneck as their
  probes allow.
- Feedback frames are not encrypted or authenticated. Someone who can inject
  UDP packets into the connection's 5-tuple can forge reports and so change
  that connection's repair rate or pacing rate. They cannot inject or read
  data this way, since data frames still go through the connection's
  filters.
- Pacing delays packets in the send queue. When the queue's limits are
  reached, the queue drops packets as it does without pacing.
