#!/usr/bin/env python3
"""Network simulation for multipath, adaptive UDP FEC, pacing and the relay
traffic policy.

Builds a small internet out of Linux network namespaces: a core router, a
public server namespace with a STUN server and an EasyTier shared node, and
for each site a home router (optionally NAT, optionally blocking inbound
IPv6) in front of a host. Links are shaped with htb and netem: rate, one-way
delay, jitter, random or bursty loss, buffer depth, UDP policers and
per-destination bottlenecks. Each scenario runs EasyTier with several sets
of flags on a fresh copy of its topology and measures ping, TCP and UDP
through the tunnel with iperf3.

Run as root on Linux:  netsim.py --bin target/release --out results [--group fec] [--only name]
"""

import argparse
import json
import math
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
ARGS = None

# ---------------------------------------------------------------- helpers


def sh(cmd, check=True, capture=False, timeout=60):
    if os.environ.get("NETSIM_TRACE"):
        print("+", cmd, flush=True)
    res = subprocess.run(cmd, shell=True, text=True, timeout=timeout,
                         stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                         stderr=subprocess.PIPE)
    if check and res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {cmd}\n{res.stderr}")
    return res.stdout if capture else res.returncode


def nsx(ns, cmd, **kw):
    return sh(f"ip netns exec {ns} {cmd}", **kw)


def try_sh(cmd):
    try:
        sh(cmd, check=False, timeout=20)
    except Exception:
        pass


# --------------------------------------------------------------- topology


def link(rate=100, delay=5, loss=0.0, burst=None, jitter=0, queue_ms=50,
         v6=None, police_udp=None, dst=None):
    """One direction of a link. rate in Mbit/s, delay one-way ms, loss in %.
    burst=(p%, r%) uses netem's Gilbert-Elliott model instead of random
    loss. v6=link(...) shapes IPv6 separately, as if it took another route.
    police_udp=(Mbit/s, burst KB) drops UDP above that rate.
    dst=[(cidr, link(...))] gives traffic to those destinations its own
    bottleneck."""
    return dict(rate=rate, delay=delay, loss=loss, burst=burst, jitter=jitter,
                queue_ms=queue_ms, v6=v6, police_udp=police_udp, dst=dst or [])


def netem_args(spec):
    rate_bps = spec["rate"] * 1e6
    pkt_bits = 1400 * 8
    in_flight = rate_bps * (spec["delay"] + spec["jitter"]) / 1000 / pkt_bits
    queue = max(16, rate_bps * spec["queue_ms"] / 1000 / pkt_bits)
    args = f"delay {spec['delay']}ms"
    if spec["jitter"]:
        args += f" {spec['jitter']}ms distribution normal"
    args += f" limit {int(in_flight + queue + 16)}"
    if spec["burst"]:
        p, r = spec["burst"]
        args += f" loss gemodel {p}% {r}%"
    elif spec["loss"]:
        args += f" loss random {spec['loss']}%"
    return args


def shape(ns, dev, spec):
    if spec is None:
        return
    tc = f"ip netns exec {ns} tc"
    try_sh(f"ip netns exec {ns} ethtool -K {dev} tso off gso off gro off")
    sh(f"{tc} qdisc add dev {dev} root handle 1: htb default 10 r2q 1000")
    classes = [(10, spec)]
    if spec["v6"]:
        classes.append((20, spec["v6"]))
    for i, (_, sub) in enumerate(spec["dst"]):
        classes.append((30 + i, sub))
    for cid, sub in classes:
        sh(f"{tc} class add dev {dev} parent 1: classid 1:{cid} htb rate {sub['rate']}mbit "
           f"ceil {sub['rate']}mbit quantum 1514")
        sh(f"{tc} qdisc add dev {dev} parent 1:{cid} handle {cid}: netem {netem_args(sub)}")
    if spec["police_udp"]:
        rate, burst = spec["police_udp"]
        sh(f"{tc} filter add dev {dev} parent 1: protocol ip prio 1 u32 match ip protocol 17 0xff "
           f"police rate {rate}mbit burst {burst}k drop flowid 1:10")
    for i, (cidr, _) in enumerate(spec["dst"]):
        sh(f"{tc} filter add dev {dev} parent 1: protocol ip prio 2 u32 match ip dst {cidr} "
           f"flowid 1:{30 + i}")
    if spec["v6"]:
        sh(f"{tc} filter add dev {dev} parent 1: protocol ipv6 prio 3 u32 match u32 0 0 flowid 1:20")


class Net:
    """The simulated internet. Sites are numbered from 1."""

    def __init__(self):
        self.namespaces = []
        self.procs = []
        self.site_count = 0
        self.routers = {}
        self.add_ns("core")
        sh("ip netns exec core ip link add br0 type bridge")
        sh("ip netns exec core ip link set br0 up")
        sh("ip netns exec core ip addr add 100.64.0.1/16 dev br0")
        sh("ip netns exec core ip -6 addr add 2001:db8::1/64 dev br0 nodad")
        for k in ("net.ipv4.conf.all.send_redirects=0", "net.ipv4.conf.br0.send_redirects=0"):
            sh(f"ip netns exec core sysctl -qw {k}")
        self.add_ns("srv")
        self.attach("srv", ["100.64.0.2", "100.64.0.3"], ["2001:db8::2", "2001:db8::3"], None)

    def add_ns(self, ns):
        try_sh(f"ip netns del {ns}")
        sh(f"ip netns add {ns}")
        self.namespaces.append(ns)
        nsx(ns, "ip link set lo up")
        for k in ("net.ipv4.ip_forward=1", "net.ipv6.conf.all.forwarding=1",
                  "net.ipv4.conf.all.rp_filter=0", "net.ipv4.conf.default.rp_filter=0",
                  "net.ipv6.conf.all.accept_dad=0", "net.ipv6.conf.default.accept_dad=0",
                  "net.ipv6.conf.all.accept_ra=0", "net.ipv6.conf.default.accept_ra=0",
                  "net.ipv4.conf.all.accept_redirects=0", "net.ipv6.conf.all.accept_redirects=0"):
            nsx(ns, f"sysctl -qw {k}")

    def attach(self, ns, v4s, v6s, spec):
        """Connects ns to the core bridge. spec shapes ns's upload; its
        download uses the same spec."""
        outer = f"c-{ns}"[:15]
        sh(f"ip link add {outer} netns core type veth peer name wan netns {ns}")
        sh(f"ip netns exec core ip link set {outer} master br0 up")
        nsx(ns, "ip link set wan up")
        for ip in v4s:
            nsx(ns, f"ip addr add {ip}/16 dev wan")
        for ip in v6s:
            nsx(ns, f"ip -6 addr add {ip}/64 dev wan nodad")
        nsx(ns, "ip route add default via 100.64.0.1")
        nsx(ns, "ip -6 route add default via 2001:db8::1")
        shape(ns, "wan", spec)
        shape("core", outer, spec)

    def add_site(self, nat="none", v6=True, block_v6_inbound=False, up=None, down=None):
        """A home router. nat: none, cone (port-restricted cone) or sym.
        up shapes the upload, down the download (default: same as up)."""
        self.site_count += 1
        k = self.site_count
        r = f"r{k}"
        self.add_ns(r)
        wan4, wan6 = f"100.64.1.{k}", f"2001:db8::1:{k}"
        down = down or up
        outer = f"c-{r}"
        sh(f"ip link add {outer} netns core type veth peer name wan netns {r}")
        sh(f"ip netns exec core ip link set {outer} master br0 up")
        nsx(r, "ip link set wan up")
        nsx(r, f"ip addr add {wan4}/16 dev wan")
        nsx(r, f"ip -6 addr add {wan6}/64 dev wan nodad")
        nsx(r, "ip route add default via 100.64.0.1")
        nsx(r, "ip -6 route add default via 2001:db8::1")
        shape(r, "wan", up)
        shape("core", outer, down)
        if nat == "none":
            lan4 = f"100.65.{k}"
            sh(f"ip netns exec core ip route add {lan4}.0/24 via {wan4}")
        else:
            lan4 = f"192.168.{k}"
            rnd = " --random" if nat == "sym" else ""
            nsx(r, f"iptables -t nat -A POSTROUTING -o wan -j MASQUERADE{rnd}")
            nsx(r, "iptables -A FORWARD -i wan -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT")
            nsx(r, "iptables -A FORWARD -i wan -j DROP")
        lan6 = f"2001:db8:{k}::"
        if v6:
            sh(f"ip netns exec core ip -6 route add {lan6}/64 via {wan6}")
            if block_v6_inbound:
                nsx(r, "ip6tables -A FORWARD -i wan -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT")
                nsx(r, "ip6tables -A FORWARD -i wan -p ipv6-icmp -j ACCEPT")
                nsx(r, "ip6tables -A FORWARD -i wan -j DROP")
        self.routers[k] = dict(ns=r, wan4=wan4, wan6=wan6, lan4=lan4, lan6=lan6 if v6 else None)
        return k

    def add_host(self, ns, sites):
        """A host with one NIC per site, the first one as default route."""
        self.add_ns(ns)
        for i, k in enumerate(sites):
            rt = self.routers[k]
            dev = f"eth{i}"
            sh(f"ip link add {dev} netns {ns} type veth peer name lan{i}{ns} netns {rt['ns']}")
            nsx(rt["ns"], f"ip link set lan{i}{ns} up")
            nsx(ns, f"ip link set {dev} up")
            nsx(rt["ns"], f"ip addr add {rt['lan4']}.1/24 dev lan{i}{ns}")
            nsx(ns, f"ip addr add {rt['lan4']}.2/24 dev {dev}")
            metric = 100 * (i + 1)
            nsx(ns, f"ip route add default via {rt['lan4']}.1 dev {dev} metric {metric}")
            if rt["lan6"]:
                nsx(rt["ns"], f"ip -6 addr add {rt['lan6']}1/64 dev lan{i}{ns} nodad")
                nsx(ns, f"ip -6 addr add {rt['lan6']}2/64 dev {dev} nodad")
                nsx(ns, f"ip -6 route add default via {rt['lan6']}1 dev {dev} metric {metric}")

    def spawn(self, ns, args, log):
        f = open(log, "w")
        p = subprocess.Popen(["ip", "netns", "exec", ns] + args, stdout=f, stderr=subprocess.STDOUT,
                             start_new_session=True)
        self.procs.append(p)
        return p

    def close(self):
        for p in self.procs:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except Exception:
                pass
        deadline = time.time() + 5
        for p in self.procs:
            try:
                p.wait(max(0.1, deadline - time.time()))
            except Exception:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except Exception:
                    pass
        for ns in reversed(self.namespaces):
            try_sh(f"ip netns pids {ns} | xargs -r kill -9")
            try_sh(f"ip netns del {ns}")


# --------------------------------------------------------------- easytier

STUN = ["--stun-servers", "100.64.0.2:3478", "100.64.0.3:3478",
        "--stun-servers-v6", "[2001:db8::2]:3478", "[2001:db8::3]:3478"]
LISTEN = ["-l", "udp://0.0.0.0:11010", "udp://[::]:11010"]
SERVER = "udp://100.64.0.2:11010"
VIP = {"a": "10.144.144.1", "b": "10.144.144.2"}

MP_IP = ["--enable-multipath-ip"]
MP_NIC = ["--enable-multipath-multi-nic"]
MP_RELAY = ["--enable-multipath-relay"]
PKT = ["--multipath-packet-level"]
FEC = ["--enable-udp-fec"]
FEC_A = FEC + ["--enable-udp-fec-adaptive"]
FEC_AP = FEC_A + ["--enable-udp-pacing"]
ALL = MP_IP + MP_NIC + MP_RELAY + FEC_AP
ALL_NO_PACING = MP_IP + MP_NIC + MP_RELAY + FEC_A


def bin_path(name):
    return os.path.join(ARGS.bin, name)


def start_server(net, logdir, flags):
    args = [bin_path("easytier-core"), "--network-name", "pubnet", "--network-secret", "pubsecret",
            "--no-tun", "--hostname", "server", "-r", "127.0.0.1:15888",
            "-l", "udp://0.0.0.0:11010", "udp://[::]:11010", "tcp://0.0.0.0:11010",
            "--console-log-level", "warn", "--file-log-level", "info", "--file-log-dir",
            os.path.join(logdir, "server")] + STUN + flags
    net.spawn("srv", args, os.path.join(logdir, "server.out"))


def start_node(net, logdir, name, flags):
    args = [bin_path("easytier-core"), "--network-name", "simnet", "--network-secret", "simsecret",
            "-i", VIP[name], "--hostname", f"node-{name}", "-r", "127.0.0.1:15888",
            "-p", SERVER, "--console-log-level", "warn", "--file-log-level", "info",
            "--file-log-dir", os.path.join(logdir, name)] + LISTEN + STUN + flags
    net.spawn(name, args, os.path.join(logdir, f"{name}.out"))


def cli(ns, args, timeout=15):
    out = nsx(ns, f"{bin_path('easytier-cli')} -p 127.0.0.1:15888 {args}", capture=True,
              check=False, timeout=timeout)
    return out


def cli_json(ns, args):
    out = cli(ns, args)
    try:
        return json.loads(out)
    except Exception:
        return None


def direct_conns(ns, peer_host):
    pairs = cli_json(ns, "-v peer list") or []
    conns = []
    for pair in pairs:
        route = pair.get("route") or {}
        if route.get("hostname") != peer_host:
            continue
        for c in (pair.get("peer") or {}).get("conns", []):
            if c.get("is_closed"):
                continue
            t = c.get("tunnel") or {}
            conns.append(dict(
                type=t.get("tunnel_type"),
                local=(t.get("local_addr") or {}).get("url"),
                remote=(t.get("remote_addr") or {}).get("url"),
                client=c.get("is_client"),
                fec=c.get("fec"),
                stats=c.get("stats"),
            ))
    return conns


def conn_summary(conns):
    return ", ".join(sorted(f"{c['type']} {c['local'] or '?'}->{c['remote'] or '?'}" for c in conns))


def wait_reachable(timeout=90):
    deadline = time.time() + timeout
    start = time.time()
    while time.time() < deadline:
        if nsx("a", f"ping -c 1 -W 1 {VIP['b']}", check=False) == 0:
            return time.time() - start
        time.sleep(0.5)
    return None


def wait_direct(expect, timeout):
    """Waits until node a has at least `expect` direct connections to b.
    Returns (seconds, conns)."""
    start = time.time()
    conns = []
    while time.time() - start < timeout:
        conns = direct_conns("a", "node-b")
        if len(conns) >= expect:
            return time.time() - start, conns
        time.sleep(1)
    return None, conns


# ----------------------------------------------------------- measurements


def ping(count=30, interval=0.2):
    out = nsx("a", f"ping -c {count} -i {interval} {VIP['b']}", capture=True, check=False,
              timeout=count * interval + 15)
    res = {"rtts": []}
    for line in out.splitlines():
        if "time=" in line:
            res["rtts"].append(float(line.split("time=")[1].split()[0]))
        if "packet loss" in line:
            res["loss_pct"] = float(line.split("%")[0].split()[-1])
        if "min/avg/max" in line:
            parts = line.split("=")[1].split()[0].split("/")
            res["rtt_avg_ms"] = float(parts[1])
            res["rtt_max_ms"] = float(parts[2])
    return res


class Iperf:
    def __init__(self, net, logdir):
        self.p = net.spawn("b", ["iperf3", "-s", "-B", VIP["b"]], os.path.join(logdir, "iperf-server.out"))
        time.sleep(0.5)

    @staticmethod
    def run(extra, duration):
        out = nsx("a", f"iperf3 -c {VIP['b']} -J -t {duration} {extra}", capture=True, check=False,
                  timeout=duration + 40)
        try:
            return json.loads(out)
        except Exception:
            return {"error": out[-500:]}


def tcp(parallel, duration=12):
    j = Iperf.run(f"-P {parallel} -O 2", duration)
    end = j.get("end") or {}
    recv = end.get("sum_received") or {}
    sent = end.get("sum_sent") or {}
    if not recv:
        return {"error": str(j.get("error", "no result"))[:200]}
    return {"mbps": round(recv["bits_per_second"] / 1e6, 2),
            "retransmits": sent.get("retransmits")}


def udp(rate_mbit, duration=10):
    j = Iperf.run(f"-u -b {rate_mbit}M -l 1200", duration)
    s = (j.get("end") or {}).get("sum") or {}
    if not s:
        return {"error": str(j.get("error", "no result"))[:200]}
    return {"mbps": round(s.get("bits_per_second", 0) / 1e6, 2),
            "loss_pct": round(s.get("lost_percent", 0), 3)}


def failover(duration=24, cut_at=8):
    """Four TCP streams for `duration` seconds; the second NIC of node a goes
    down after `cut_at` seconds. Reports throughput per second."""
    proc = subprocess.Popen(f"ip netns exec a iperf3 -c {VIP['b']} -J -t {duration} -P 4 -i 1",
                            shell=True, stdout=subprocess.PIPE, text=True)
    time.sleep(cut_at)
    nsx("a", "ip link set eth1 down")
    out, _ = proc.communicate(timeout=duration + 40)
    try:
        j = json.loads(out)
        series = [round(i["sum"]["bits_per_second"] / 1e6, 1) for i in j["intervals"]]
    except Exception:
        return {"error": out[-300:]}
    before = series[2:cut_at]
    after = series[cut_at:cut_at + 6]
    tail = series[cut_at + 6:]
    avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None
    return {"before_mbps": avg(before), "first_6s_after_mbps": avg(after),
            "min_after_mbps": min(after) if after else None, "later_mbps": avg(tail),
            "series": series}


def num(v):
    """JSON carries 64-bit counters as strings."""
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


def fec_summary(conns):
    best = None
    for c in conns:
        f = c.get("fec") or {}
        if f.get("active") and (best is None or num(f.get("tx_sources")) > num(best.get("tx_sources"))):
            best = f
    if not best:
        return None
    keys = ["adaptive", "redundancy_percent", "peer_random_loss_permille", "peer_burst_loss_permille",
            "tx_sources", "tx_repairs", "rx_sources", "rx_repairs", "recovered",
            "pacing", "pacing_rate_bps", "bandwidth_estimate_bps", "rtt_us", "min_rtt_us",
            "pacing_congestion_events"]
    return {k: best.get(k) for k in keys if k in best}


PUNCH_PATTERNS = {
    "punch_start": "start hole punching",
    "punch_found": "found peer to do hole punching",
    "punch_ok": "hole punching transport admitted",
    "punch_fail": "hole punching failed",
}


def node_diag(logdir, name):
    """The NAT type the node detected and how its hole punching went."""
    diag = {}
    info = cli_json(name, "-o json node") or {}
    stun = info.get("stun_info") or {}
    diag["udp_nat"] = stun.get("udp_nat_type")
    diag["tcp_nat"] = stun.get("tcp_nat_type")
    diag["public_ip"] = stun.get("public_ip")
    counts = {k: 0 for k in PUNCH_PATTERNS}
    samples = []
    for root, _, files in os.walk(os.path.join(logdir, name)):
        for fname in files:
            with open(os.path.join(root, fname), errors="replace") as f:
                for line in f:
                    for key, pat in PUNCH_PATTERNS.items():
                        if pat in line:
                            counts[key] += 1
                            if key == "punch_fail" and len(samples) < 3:
                                samples.append(line.strip()[-220:])
    diag.update(counts)
    if samples:
        diag["fail_samples"] = samples
    return diag


def path_counters(node):
    """Per path of `node`: packets sent other than probes, and round trip."""
    j = cli_json(node, "-o json peer multipath")
    out = {}
    for d in (((j or {}).get("stats") or j or {}).get("destinations")) or []:
        for p in d.get("paths", []):
            out[p.get("label")] = (int(p.get("sent_packets", 0)) - int(p.get("probes", 0)),
                                   round(int(p.get("rtt_us", 0)) / 1000))
    return out


def multipath_summary():
    j = cli_json("a", "-o json peer multipath")
    if not j:
        return None
    dests = ((j.get("stats") or j).get("destinations")) or []
    paths = []
    for d in dests:
        for p in d.get("paths", []):
            paths.append({"via": p.get("label"), "relay": p.get("relay", False),
                          "mbps": round(int(p.get("bandwidth_bps", 0)) / 1e6, 1),
                          "rtt_ms": round(int(p.get("rtt_us", 0)) / 1000, 1),
                          "sent_mb": round(int(p.get("sent_bytes", 0)) / 1e6, 1)})
    return paths


# --------------------------------------------------------------- scenarios


class Scenario:
    def __init__(self, name, group, desc, build, configs, tests, expect_direct=1,
                 direct_timeout=75, server_flags=None, check=None):
        self.name, self.group, self.desc = name, group, desc
        self.build, self.configs, self.tests = build, configs, tests
        self.expect_direct = expect_direct
        self.direct_timeout = direct_timeout
        self.server_flags = server_flags or []
        self.check = check


def single(nat_a="none", nat_b="none", up_a=None, up_b=None, v6=True, block_a=False, block_b=False):
    def build(net):
        a = net.add_site(nat_a, v6=v6, block_v6_inbound=block_a, up=up_a or link())
        b = net.add_site(nat_b, v6=v6, block_v6_inbound=block_b, up=up_b or link())
        net.add_host("a", [a])
        net.add_host("b", [b])
    return build


def dual(nat_a1="none", nat_a2="none", nat_b="none", a1=None, a2=None, b=None, v6=False):
    def build(net):
        s1 = net.add_site(nat_a1, v6=v6, up=a1 or link())
        s2 = net.add_site(nat_a2, v6=v6, up=a2 or link())
        sb = net.add_site(nat_b, v6=v6, up=b or link(rate=300, delay=2))
        net.add_host("a", [s1, s2])
        net.add_host("b", [sb])
    return build


def cross_isp(direct, nat="cone", server_link=None):
    """Both sites reach the public server at 100 Mbit/s, but traffic between
    the two sites is limited to `direct`, as between two ISPs that peer
    badly."""
    def build(net):
        # Site numbers are 1 and 2, so the other site's WAN address is known.
        up1 = link(rate=100, delay=8, dst=[("100.64.1.2/32", direct)])
        up2 = link(rate=100, delay=8, dst=[("100.64.1.1/32", direct)])
        a = net.add_site(nat, v6=False, up=up1)
        b = net.add_site(nat, v6=False, up=up2)
        net.add_host("a", [a])
        net.add_host("b", [b])
    return build


def scenarios():
    S = []
    # ---------------------------------------------------- multipath gains
    S.append(Scenario(
        "mp_dualwan_public", "multipath",
        "A has two uplinks (40 Mbit/s 10 ms, 20 Mbit/s 25 ms), both with public IPv4; B 300 Mbit/s",
        dual(a1=link(40, 10), a2=link(20, 25)),
        [("baseline", []), ("multi-nic", MP_NIC), ("multi-nic+packet", MP_NIC + PKT)],
        ["ping", "tcp1", "tcp8"], expect_direct=2))
    S.append(Scenario(
        "mp_dualwan_nat", "multipath",
        "Same uplinks, each behind its own port-restricted cone NAT; B behind a cone NAT",
        dual("cone", "cone", "cone", a1=link(40, 10), a2=link(20, 25)),
        [("baseline", []), ("multi-nic", MP_NIC), ("multi-nic+packet", MP_NIC + PKT)],
        ["ping", "tcp1", "tcp8"], expect_direct=2, direct_timeout=100))
    S.append(Scenario(
        "mp_v4_nat_v6_public", "multipath",
        "One NIC each; IPv4 behind cone NAT and IPv6 public take different routes, 30 Mbit/s each",
        single("cone", "cone", up_a=link(30, 10, v6=link(30, 15)), up_b=link(30, 10, v6=link(30, 15))),
        [("baseline", []), ("ip", MP_IP), ("ip+packet", MP_IP + PKT)],
        ["ping", "tcp1", "tcp8"], expect_direct=2, direct_timeout=100))
    S.append(Scenario(
        "mp_v6_inbound_blocked", "multipath",
        "As above, but A's router blocks inbound IPv6: only A can open the IPv6 connection",
        single("cone", "cone", up_a=link(30, 10, v6=link(30, 15)), up_b=link(30, 10, v6=link(30, 15)),
               block_a=True),
        [("ip", MP_IP)],
        ["ping", "tcp8"], expect_direct=2, direct_timeout=100))
    S.append(Scenario(
        "mp_relay", "multipath",
        "Sites reach the public server at 100 Mbit/s, but only 15 Mbit/s between each other",
        cross_isp(link(15, 20)),
        [("baseline", []), ("relay", MP_RELAY), ("relay+packet", MP_RELAY + PKT)],
        ["ping", "tcp1", "tcp8"]))
    S.append(Scenario(
        "mp_mismatched", "multipath",
        "Two public uplinks of very different quality: 50 Mbit/s 5 ms and 10 Mbit/s 120 ms",
        dual(a1=link(50, 5), a2=link(10, 120)),
        [("baseline", []), ("multi-nic", MP_NIC), ("multi-nic+packet", MP_NIC + PKT)],
        ["ping", "tcp1", "tcp8"], expect_direct=2))
    S.append(Scenario(
        "mp_failover", "multipath",
        "Two public 30 Mbit/s uplinks; the second goes down during a transfer",
        dual(a1=link(30, 10), a2=link(30, 10)),
        [("multi-nic", MP_NIC), ("multi-nic+packet", MP_NIC + PKT)],
        ["failover"], expect_direct=2))
    # ------------------------------------------- hole punching compatibility
    for name, nats, desc in [
        ("punch_cone_cone", ("cone", "cone"), "Both behind port-restricted cone NATs"),
        ("punch_sym_cone", ("sym", "cone"), "A behind a symmetric NAT, B behind a cone NAT"),
        ("punch_sym_sym", ("sym", "sym"), "Both behind symmetric NATs (expected to stay relayed)"),
    ]:
        S.append(Scenario(
            name, "punch", desc + "; IPv4 only, 50 Mbit/s 10 ms",
            single(nats[0], nats[1], up_a=link(50, 10), up_b=link(50, 10), v6=False),
            [("baseline", []), ("all-features", ALL), ("all-no-pacing", ALL_NO_PACING)],
            ["ping", "tcp8"], expect_direct=0 if nats == ("sym", "sym") else 1, direct_timeout=90))
    S.append(Scenario(
        "punch_dual_nat", "punch",
        "A has two uplinks behind separate cone NATs, B behind a cone NAT",
        dual("cone", "cone", "cone", a1=link(30, 10), a2=link(30, 10)),
        [("baseline", []), ("multi-nic", MP_NIC), ("all-features", ALL),
         ("all-no-pacing", ALL_NO_PACING)],
        ["ping", "tcp8"], expect_direct=2, direct_timeout=120))
    S.append(Scenario(
        "punch_dual_nat_mixed", "punch",
        "A's first uplink behind a cone NAT, second behind a symmetric NAT; B behind a cone NAT",
        dual("cone", "sym", "cone", a1=link(30, 10), a2=link(30, 10)),
        [("baseline", []), ("multi-nic", MP_NIC)],
        ["ping", "tcp8"], expect_direct=2, direct_timeout=120))
    # ------------------------------------------------------------ UDP FEC
    fec_configs = [("no-fec", []), ("fec", FEC), ("fec+adaptive", FEC_A),
                   ("fec+adaptive+pacing", FEC_AP)]
    for name, desc, spec in [
        ("fec_clean", "Clean 100 Mbit/s path, 20 ms RTT", link(100, 10)),
        ("fec_loss_1", "50 Mbit/s, 40 ms RTT, 1% random loss each way", link(50, 20, loss=1)),
        ("fec_loss_3", "50 Mbit/s, 40 ms RTT, 3% random loss each way", link(50, 20, loss=3)),
        ("fec_loss_6", "50 Mbit/s, 40 ms RTT, 6% random loss each way", link(50, 20, loss=6)),
        ("fec_burst", "50 Mbit/s, 40 ms RTT, ~2% loss in bursts of ~8 packets",
         link(50, 20, burst=(0.25, 12.5))),
        ("fec_mobile", "20 Mbit/s, 120 ms RTT, 10 ms jitter, 2% random loss",
         link(20, 60, loss=2, jitter=10)),
        ("fec_policer", "100 Mbit/s line, but UDP policed to 20 Mbit/s with a 32 KB bucket",
         link(100, 15, police_udp=(20, 32))),
        ("fec_shallow", "30 Mbit/s with a 5 ms buffer and 0.5% loss", link(30, 15, loss=0.5, queue_ms=5)),
    ]:
        S.append(Scenario(name, "fec", desc, single(up_a=spec, up_b=spec, v6=False),
                          fec_configs, ["ping", "tcp1", "tcp4", "udp"]))
    # ------------------------------------------------------- all together
    S.append(Scenario(
        "combo_everything", "combo",
        "A: two uplinks behind cone NATs with public IPv6, 1% loss; B: cone NAT + IPv6; "
        "server limits total foreign relay to 10 Mbit/s",
        dual("cone", "cone", "cone", a1=link(30, 10, loss=1), a2=link(20, 20, loss=1),
             b=link(100, 5), v6=True),
        [("baseline", []), ("all", ALL), ("all+packet", ALL + PKT)],
        ["ping", "tcp1", "tcp8"], expect_direct=2, direct_timeout=120,
        server_flags=["--foreign-relay-total-bps-limit", "1250000"]))
    S.append(Scenario(
        "combo_relay_quota_throttle", "combo",
        "Relay multipath while the server throttles the network to 1 Mbit/s after a 40 MiB quota",
        cross_isp(link(15, 20)),
        [("relay", MP_RELAY + PKT)],
        ["tcp8_long", "relay_stats"],
        server_flags=["--foreign-network-traffic-quota-mb", "40",
                      "--foreign-network-quota-exceeded-bps", "125000"]))
    S.append(Scenario(
        "combo_relay_quota_ban", "combo",
        "Relay multipath while the server bans the network after a 40 MiB quota",
        cross_isp(link(15, 20)),
        [("relay", MP_RELAY + PKT)],
        ["tcp8_long", "relay_stats"],
        server_flags=["--foreign-network-traffic-quota-mb", "40",
                      "--foreign-network-quota-exceeded-bps", "0"]))
    return S


def run_config(sc, label, flags, outdir):
    logdir = os.path.join(outdir, "logs", sc.name, label)
    os.makedirs(logdir, exist_ok=True)
    res = {"scenario": sc.name, "group": sc.group, "config": label, "flags": " ".join(flags)}
    net = Net()
    try:
        sc.build(net)
        net.spawn("srv", [sys.executable, os.path.join(HERE, "stun_server.py"),
                          "100.64.0.2,100.64.0.3", "2001:db8::2,2001:db8::3"],
                  os.path.join(logdir, "stun.out"))
        start_server(net, logdir, sc.server_flags)
        time.sleep(1)
        start_node(net, logdir, "a", flags)
        start_node(net, logdir, "b", flags)
        res["reachable_s"] = wait_reachable()
        if res["reachable_s"] is None:
            res["error"] = "b never became reachable"
            return res
        expect = sc.expect_direct
        if not flags or flags == [] or not any(f.startswith("--enable-multipath") for f in flags):
            expect = min(expect, 1)
        t, conns = wait_direct(expect, sc.direct_timeout) if expect else (None, direct_conns("a", "node-b"))
        if expect == 0:
            time.sleep(15)
            conns = direct_conns("a", "node-b")
        res["direct_s"] = None if t is None else round(t, 1)
        res["direct_conns"] = len(conns)
        res["conns"] = conn_summary(conns)
        Iperf(net, logdir)
        for test in sc.tests:
            if test == "ping":
                res["ping"] = ping()
            elif test == "tcp1":
                res["tcp1"] = tcp(1)
            elif test == "tcp4":
                res["tcp4"] = tcp(4)
            elif test == "tcp8":
                res["tcp8"] = tcp(8)
            elif test == "tcp8_long":
                res["tcp8_long"] = tcp(8, duration=40)
            elif test == "udp":
                res["udp"] = udp(8)
            elif test == "failover":
                res["failover"] = failover()
            elif test == "relay_stats":
                res["relay_stats"] = cli_json("srv", "-o json relay-traffic list --all")
        if "ping" in sc.tests:
            # Sparse traffic after the transfers, when the paths are idle:
            # one ping a second, as in interactive use.
            before = {n: path_counters(n) for n in ("a", "b")}
            res["ping_idle"] = ping(count=20, interval=1)
            # Which paths each side sent the echoes on, with each path's
            # round trip as the sender saw it when they started.
            res["idle_paths"] = {
                n: {label: f"{sent - before[n].get(label, (0, 0))[0]}p@{before[n].get(label, (0, rtt))[1]}ms"
                    for label, (sent, rtt) in path_counters(n).items()
                    if sent - before[n].get(label, (0, 0))[0] > 0}
                for n in ("a", "b")}
        final = direct_conns("a", "node-b")
        res["final_conns"] = conn_summary(final)
        res["fec"] = fec_summary(final)
        res["paths"] = multipath_summary()
        res["diag"] = {n: node_diag(logdir, n) for n in ("a", "b")}
    except Exception as e:
        res["error"] = f"{e}\n{traceback.format_exc()[-800:]}"
    finally:
        net.close()
        for name in ("a", "b", "server"):
            out = os.path.join(logdir, f"{name}.out")
            if os.path.exists(out) and os.path.getsize(out) > 0:
                with open(out, errors="replace") as f:
                    text = f.read()
                if "panicked" in text:
                    res.setdefault("panics", []).append(name)
    return res


def fmt(v, key=None):
    if v is None:
        return "-"
    if isinstance(v, dict):
        if "error" in v:
            return "err"
        if key in ("tcp1", "tcp4", "tcp8", "tcp8_long"):
            return f"{v['mbps']}"
        if key == "udp":
            return f"{v['mbps']} / {v['loss_pct']}%"
        if key == "ping":
            return f"{v.get('rtt_avg_ms', '-')} / {v.get('loss_pct', '-')}%"
        if key == "ping_idle":
            # Every echo, in order: shows which ones took a slower path.
            rtts = " ".join(f"{r:.0f}" for r in v.get("rtts", []))
            return f"{v.get('rtt_avg_ms', '-')} [{rtts}] / {v.get('loss_pct', '-')}%"
    return str(v)


def summarize(results, path):
    lines = ["# EasyTier network simulation", ""]
    by_sc = {}
    for r in results:
        by_sc.setdefault(r["scenario"], []).append(r)
    descs = {s.name: s.desc for s in scenarios()}
    for name, rows in by_sc.items():
        lines += [f"## {name}", "", descs.get(name, ""), ""]
        cols = ["config", "direct_s", "direct_conns", "ping", "ping_idle", "tcp1", "tcp4", "tcp8", "tcp8_long", "udp"]
        cols = [c for c in cols if any(c in r for r in rows)]
        lines.append("| " + " | ".join(cols) + " |")
        lines.append("|" + "---|" * len(cols))
        for r in rows:
            lines.append("| " + " | ".join(fmt(r.get(c), c) for c in cols) + " |")
        lines.append("")
        for r in rows:
            extra = []
            if r.get("error"):
                extra.append(f"error: `{r['error'].splitlines()[0][:200]}`")
            if r.get("panics"):
                extra.append(f"PANIC in {r['panics']}")
            if r.get("final_conns"):
                extra.append(f"conns: {r['final_conns']}")
            if r.get("idle_paths"):
                extra.append(f"idle echoes by path: {json.dumps(r['idle_paths'])}")
            if r.get("paths"):
                extra.append("paths: " + "; ".join(
                    f"{p['via']} {p['mbps']}Mb/s rtt {p['rtt_ms']} sent {p['sent_mb']}MB" for p in r["paths"]))
            if r.get("fec"):
                f = r["fec"]
                extra.append("fec: " + ", ".join(f"{k}={v}" for k, v in f.items()))
            if r.get("failover"):
                extra.append(f"failover: {json.dumps(r['failover'])}")
            if r.get("relay_stats") is not None:
                extra.append(f"relay: `{json.dumps(r['relay_stats'])[:600]}`")
            for n, d in (r.get("diag") or {}).items():
                fails = d.get("fail_samples")
                extra.append(f"{n}: nat {d.get('udp_nat')}/{d.get('tcp_nat')} punch found {d.get('punch_found')}"
                             f" start {d.get('punch_start')} ok {d.get('punch_ok')} fail {d.get('punch_fail')}"
                             + (f" `{fails[0][-160:]}`" if fails else ""))
            if extra:
                lines.append(f"- **{r['config']}**: " + " · ".join(extra))
        lines.append("")
    with open(path, "w") as f:
        f.write("\n".join(lines))


def main():
    global ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--group", default="")
    ap.add_argument("--only", default="")
    ap.add_argument("--configs", default="", help="run only these configs, comma separated")
    ap.add_argument("--repeat", type=int, default=1,
                    help="run each config this many times, to tell changes from noise")
    ap.add_argument("--list", action="store_true")
    ARGS = ap.parse_args()
    ARGS.bin = os.path.abspath(ARGS.bin)
    selected = [s for s in scenarios()
                if (not ARGS.group or s.group in ARGS.group.split(","))
                and (not ARGS.only or s.name in ARGS.only.split(","))]
    if ARGS.list:
        for s in selected:
            print(s.group, s.name, [c[0] for c in s.configs])
        return
    os.makedirs(ARGS.out, exist_ok=True)
    results = []
    jsonl = os.path.join(ARGS.out, "results.jsonl")
    for sc in selected:
        for label, flags in sc.configs:
            if ARGS.configs and label not in ARGS.configs.split(","):
                continue
            for run in range(ARGS.repeat):
                name = label if run == 0 else f"{label} #{run + 1}"
                t0 = time.time()
                print(f"== {sc.name} / {name}", flush=True)
                r = run_config(sc, name, flags, ARGS.out)
                r["elapsed_s"] = round(time.time() - t0, 1)
                print(json.dumps(r), flush=True)
                results.append(r)
                with open(jsonl, "a") as f:
                    f.write(json.dumps(r) + "\n")
                summarize(results, os.path.join(ARGS.out, "summary.md"))


if __name__ == "__main__":
    main()
