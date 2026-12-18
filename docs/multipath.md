# Multipath user guide

Multipath lets EasyTier send the traffic for one peer over several network
paths at the same time and add up their bandwidth. A path can be:

- a direct connection over IPv4 or IPv6,
- a direct connection from another local network interface, such as a
  second uplink,
- a relay peer or the public server that both nodes are connected to.

This guide explains what each switch does, how to set it up, and how to
check that it works. For the wire format and algorithms, see
[the multipath design](multipath-design.md).

## Contents

- [Before you start](#before-you-start)
- [Switches](#switches)
- [Quick start](#quick-start)
- [How the switches combine](#how-the-switches-combine)
- [Common setups](#common-setups)
- [Flow level and packet level](#flow-level-and-packet-level)
- [Checking that it works](#checking-that-it-works)
- [Compatibility](#compatibility)
- [Troubleshooting](#troubleshooting)
- [Limitations](#limitations)

## Before you start

Multipath only adds bandwidth when the paths do not share a bottleneck.

- **Helps:** two uplinks from different providers; a fixed line plus a
  mobile connection; an IPv4 route and an IPv6 route that take different
  ways through the network; a relay with spare bandwidth.
- **Does not help:** two connections over the same uplink. They compete for
  that uplink, so splitting traffic between them gives the same throughput
  as one connection, plus some reordering.

Both nodes need a version of EasyTier with multipath. Only the sending node
needs multipath enabled: every node with this version can receive multipath
traffic. To use multipath in both directions, enable it on both nodes.

## Switches

| Switch | TOML flag | What it adds |
| --- | --- | --- |
| `--enable-multipath-ip` | `enable_multipath_ip` | Connections over both IPv4 and IPv6 to each peer |
| `--enable-multipath-multi-nic` | `enable_multipath_multi_nic` | Connections from each local network interface |
| `--enable-multipath-relay` | `enable_multipath_relay` | Paths through relay peers and the public server |
| `--multipath-packet-level` | `multipath_packet_level` | Spread single packets over paths, instead of whole flows |

All switches are off by default. Any of the first three turns multipath on.
`--multipath-packet-level` only changes how traffic is spread, and has no
effect on its own.

**With every switch off, EasyTier behaves exactly as it does without
multipath**: one direct connection per peer, the usual hole punching, and the
usual relay fallback.

## Quick start

Command line:

```sh
easytier-core --network-name mynet --network-secret mysecret \
  -p tcp://public.example.com:11010 \
  --enable-multipath-ip --enable-multipath-multi-nic
```

TOML configuration:

```toml
[flags]
enable_multipath_ip = true
enable_multipath_multi_nic = true
# Optional: also use relays and the public server.
enable_multipath_relay = false
# Optional: let a single transfer use all paths at once.
multipath_packet_level = false
```

The switches can also be set through the management API
(`enable_multipath_ip`, `enable_multipath_multi_nic`,
`enable_multipath_relay` and `multipath_packet_level` in the instance's
flags). Changes affect connections made after them.

## How the switches combine

`enable_multipath_ip` and `enable_multipath_multi_nic` decide which direct
connections EasyTier keeps to each peer. Each wanted connection is a *link*:
an address family on a local network interface.

| `ip` | `multi_nic` | Direct connections per peer |
| --- | --- | --- |
| off | off | One, as without multipath |
| on | off | One over IPv4 and one over IPv6, from the default interface |
| off | on | One from each interface, made the usual way, over whichever family connects first |
| on | on | One over IPv4 and one over IPv6 from each interface |

The *default interface* is the one the operating system routes internet
traffic through. When both are on, the two switches work together: each
interface gets its own IPv4 and IPv6 connection.

`enable_multipath_relay` is independent of the two. It adds relay peers and
the public server as further paths next to the direct connections.

### How the connections are made

For each link, EasyTier uses every method it normally uses for a first
connection, so multipath works behind NAT:

- **IPv4 direct.** EasyTier dials the peer's IPv4 listeners.
- **IPv4 hole punching.** When neither side can reach the other directly,
  EasyTier punches through NAT, as it does for an ordinary connection. On
  the default interface every punching method is used. On another interface
  the UDP cone method is used, from a socket bound to that interface, so the
  hole goes through that interface's own NAT.
- **IPv6 direct.** Both sides dial each other. If one side blocks inbound
  IPv6 but the other does not, the blocked side's outgoing connection
  succeeds.

Each node plans its own links. For one peer, both nodes try to connect,
from their own interfaces.

### Several addresses on one interface

An interface often has several addresses of one family, such as IPv6
privacy addresses next to a stable one, or several IPv4 addresses. Multipath
counts connections per interface and family, not per address. Such an
interface still gets one IPv4 and one IPv6 connection, not one for every
address.

### Which interfaces count

EasyTier uses physical interfaces with an address that can reach the
internet through that interface. It leaves out:

- interfaces that are down or have no route out, such as a disconnected
  Wi-Fi adapter;
- host-only virtual networks, such as those of VMware or VirtualBox;
- loopback and link-local addresses, and EasyTier's own virtual network
  addresses.

The list is refreshed at most every 30 seconds, so a newly plugged-in uplink
is picked up within half a minute.

At most eight links are planned for each peer.

## Common setups

### Dual WAN: two uplinks on one machine

A machine with a fixed line on one interface and a 5G modem on another:

```toml
[flags]
enable_multipath_multi_nic = true
```

Each uplink gets its own connection to the peer, so traffic is spread over
both. Add `enable_multipath_ip = true` if the uplinks have IPv6 too.

On Linux, the second uplink needs a route of its own, for example a default
route with a higher metric. Otherwise the interface has no route out and is
left out.

### IPv4 behind NAT plus public IPv6

A home connection with NAT'd IPv4 and a public IPv6 address:

```toml
[flags]
enable_multipath_ip = true
```

EasyTier keeps a direct IPv6 connection, and also punches an IPv4
connection through NAT. The two often take different routes across the
internet.

### Two interfaces, each with NAT'd IPv4 and public IPv6

```toml
[flags]
enable_multipath_ip = true
enable_multipath_multi_nic = true
```

Each interface gets an IPv4 connection, made by hole punching through that
interface's NAT, and an IPv6 connection. That is up to four direct paths to
the peer.

### Adding relay bandwidth

```toml
[flags]
enable_multipath_relay = true
```

Relay peers that are connected to the destination, and the public server
when the destination is also its client, carry part of the traffic. Up to
two relay peers are used, lowest latency first. Relay paths are not used
with `p2p_only`, through relays that set `disable_relay_data`, or through
credential peers.

If you run a public server, its own relay traffic limits still apply to
multipath traffic through it.

## Flow level and packet level

Multipath can spread traffic in two ways.

**Flow level** (the default). Each connection inside the tunnel, such as one
TCP download, uses one path. New flows go to the least loaded path, relative
to its measured bandwidth. A flow stays on its path until it has been idle
for two minutes, or the path disappears.

- Never reorders packets within a flow.
- One download cannot go faster than its path. Many parallel flows, as in a
  browser, a download manager or several users, add up.

**Packet level** (`multipath_packet_level = true`). Each packet goes to the
path where it would arrive first, so a faster path carries more. The
receiving node puts the packets back in order before delivering them.

- A single download can use all paths together.
- Adds some delay: packets wait at the receiver for earlier ones on slower
  paths, up to the receiver's hold time, at most 300 ms.
- When a packet is lost for good, the next packets wait for the hold time.

Use flow level for interactive traffic and many parallel flows. Use packet
level for single large transfers over paths of similar latency.

## Checking that it works

### Paths and their bandwidth

```sh
easytier-cli peer multipath
```

The output has two tables. **Sending** lists each path this node sends on:

| Column | Meaning |
| --- | --- |
| `peer` | Destination host name and peer ID |
| `path` | Path number |
| `via` | The connection's remote address, `relay <host> (<id>)` or `public server` |
| `kind` | `direct` or `relay` |
| `bandwidth` | Measured delivery rate; `-` until measured |
| `rtt_ms` | Measured round-trip time |
| `sent_packets`, `sent` | Packets and bytes sent on this path |
| `probes` | Probe packets sent to measure an idle path |
| `alive` | Whether the path got feedback recently |

**Receiving** lists, for each node that sends multipath traffic to this one,
the reordering state:

| Column | Meaning |
| --- | --- |
| `paths` | Paths the sender is using |
| `received_packets` | Multipath packets received |
| `buffered` | Packets waiting for earlier ones |
| `hold_ms` | How long a packet may wait for an earlier one |
| `in_order`, `reordered` | Packets that arrived in order, or were put back in order |
| `late` | Packets that arrived after their gap was given up |
| `gaps_skipped` | Gaps given up after the hold time |

Add `-o json` for the raw values.

"no multipath traffic" means no data has been sent to a multipath-capable
peer over more than one path yet. Multipath only starts once there are at
least two paths and data is flowing.

### Connections

```sh
easytier-cli peer
easytier-cli -v peer list
```

The peer list shows each peer's tunnel types, for example `tcp,tcp6` for an
IPv4 and an IPv6 connection. The verbose output lists every connection with
its local and remote address, which shows the interface each one uses.

### Logs

With `--console-log-level info`, a node logs `multipath local interfaces
changed` with the interfaces it found whenever the list changes. Use this to
check which interfaces multi-NIC uses.

## Compatibility

- Nodes with multipath advertise the `multipath_v1` feature. A node only
  uses multipath, and only plans extra connections, for peers that
  advertise it. Peers with older versions get ordinary traffic and a single
  connection.
- Relay nodes without multipath forward multipath packets like any other
  packet. A relay with multipath counts them as data for its relay limits;
  an older relay counts them as control traffic.
- Multipath works with encryption and secure mode. The path is chosen
  before encryption, so each packet is encrypted once, and the multipath
  header is encrypted and authenticated with it.
- Multipath works together with UDP FEC, the adaptive FEC repair rate and
  pacing. FEC applies per connection, under multipath.

## Troubleshooting

**Only one connection to the peer.**

- Check that the peer runs a version with multipath (`multipath_v1`).
- Check that `enable_multipath_ip` or `enable_multipath_multi_nic` is set on
  at least one of the two nodes.
- With `enable_multipath_ip`: the IPv6 connection needs IPv6 on both nodes
  and at least one node accepting inbound IPv6 on its listener port. The
  IPv4 connection needs a direct route or a NAT that can be punched.
- Missing connections are retried once a minute, so allow a minute or two.

**An interface is not used for multi-NIC.**

- Check the `multipath local interfaces changed` log line.
- The interface needs a route to the internet that leaves through it. On
  Linux and macOS, add a default route for that interface with a higher
  metric. On Windows, an interface with a gateway set has one.
- An interface without IPv4 gets no IPv4 connection, and the same for IPv6.

**A NAT'd second interface gets no IPv4 connection.**

- Hole punching from a second interface only uses the cone method. It needs
  that interface's NAT, and the peer's NAT, to be open or a cone NAT. A
  symmetric NAT on that interface cannot be punched this way.

**Throughput is no higher than with one path.**

- The paths probably share a bottleneck, such as the same uplink.
- With flow level, a single transfer only uses one path. Try
  `multipath_packet_level`, or test with several parallel transfers.
- Paths with very different latency make packet level wait longer. A path
  that is much slower than the others mainly adds delay.

**Higher latency with packet level.**

- Packets wait for earlier ones on slower paths. Use flow level for
  latency-sensitive traffic, or drop the slow path.

## Limitations

- Only data packets use multipath. KCP and QUIC proxy packets, broadcast
  and control traffic use the ordinary path.
- Paths that share a bottleneck do not add up.
- From an interface other than the default one, only the UDP cone hole
  punching method is used. TCP hole punching and the symmetric NAT methods
  stay on the default interface.
- There is no IPv6 hole punching. When both nodes block inbound IPv6, no
  IPv6 connection forms.
- A node chooses its own interface for the connections it makes. Which of
  the peer's interfaces a connection reaches depends on the routes.
- Interfaces without a route to the internet are not used, so two machines
  linked by a cable without a gateway do not get a multi-NIC path over it.
- Platforms where EasyTier cannot list interfaces, such as mobile apps, do
  not use multi-NIC. `enable_multipath_ip` still works there.
