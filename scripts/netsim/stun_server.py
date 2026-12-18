#!/usr/bin/env python3
"""A small classic STUN server (RFC 3489/5780 behaviour tests) for netsim.

It listens on every combination of two IP addresses and two ports, so a
client can ask for a response from another IP or port with CHANGE-REQUEST
and tell cone NATs from symmetric ones. It also answers TCP binding
requests on the same addresses.
"""

import socket
import struct
import sys
import threading

MAGIC = 0x2112A442
BINDING_REQUEST = 0x0001
BINDING_RESPONSE = 0x0101
ATTR_MAPPED = 0x0001
ATTR_CHANGE_REQUEST = 0x0003
ATTR_CHANGED = 0x0005
ATTR_XOR_MAPPED = 0x0020
ATTR_OTHER = 0x802C


def encode_addr(addr, xor, tid):
    ip, port = addr[0], addr[1]
    if ":" in ip:
        family, raw = 0x02, socket.inet_pton(socket.AF_INET6, ip)
    else:
        family, raw = 0x01, socket.inet_pton(socket.AF_INET, ip)
    if xor:
        port ^= MAGIC >> 16
        key = struct.pack("!I", MAGIC) + tid
        raw = bytes(b ^ key[i] for i, b in enumerate(raw))
    return struct.pack("!BBH", 0, family, port) + raw


def attr(kind, value):
    pad = (4 - len(value) % 4) % 4
    return struct.pack("!HH", kind, len(value)) + value + b"\0" * pad


def parse(data):
    """Returns (transaction id, change ip, change port) or None."""
    if len(data) < 20:
        return None
    kind, length, cookie = struct.unpack("!HHI", data[:8])
    tid = data[8:20]
    if kind != BINDING_REQUEST or len(data) < 20 + length:
        return None
    change_ip = change_port = False
    pos = 20
    while pos + 4 <= 20 + length:
        a_kind, a_len = struct.unpack("!HH", data[pos:pos + 4])
        value = data[pos + 4:pos + 4 + a_len]
        if a_kind == ATTR_CHANGE_REQUEST and len(value) >= 4:
            flags = struct.unpack("!I", value[:4])[0]
            change_ip = bool(flags & 0x04)
            change_port = bool(flags & 0x02)
        pos += 4 + a_len + (4 - a_len % 4) % 4
    return cookie, tid, change_ip, change_port


def response(cookie, tid, client, other):
    body = attr(ATTR_MAPPED, encode_addr(client, False, tid))
    if cookie == MAGIC:
        body += attr(ATTR_XOR_MAPPED, encode_addr(client, True, tid))
    if other is not None:
        body += attr(ATTR_CHANGED, encode_addr(other, False, tid))
        body += attr(ATTR_OTHER, encode_addr(other, False, tid))
    return struct.pack("!HHI", BINDING_RESPONSE, len(body), cookie) + tid + body


def serve(ips, ports):
    family = socket.AF_INET6 if ":" in ips[0] else socket.AF_INET
    socks = {}
    for ip in ips:
        for port in ports:
            s = socket.socket(family, socket.SOCK_DGRAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((ip, port))
            socks[(ip, port)] = s
    other_ip = {ips[0]: ips[-1], ips[-1]: ips[0]}
    other_port = {ports[0]: ports[-1], ports[-1]: ports[0]}

    def udp_loop(local):
        s = socks[local]
        while True:
            data, client = s.recvfrom(2048)
            req = parse(data)
            if req is None:
                continue
            cookie, tid, change_ip, change_port = req
            ip = other_ip[local[0]] if change_ip else local[0]
            port = other_port[local[1]] if change_port else local[1]
            other = (other_ip[local[0]], other_port[local[1]])
            if len(ips) < 2:
                other = None
            socks[(ip, port)].sendto(response(cookie, tid, client[:2], other), client)

    def tcp_loop(local):
        srv = socket.socket(family, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(local)
        srv.listen(64)
        while True:
            conn, client = srv.accept()
            threading.Thread(target=tcp_conn, args=(conn, client), daemon=True).start()

    def recv_exact(conn, n):
        data = b""
        while len(data) < n:
            chunk = conn.recv(n - len(data))
            if not chunk:
                break
            data += chunk
        return data

    def tcp_conn(conn, client):
        try:
            conn.settimeout(10)
            while True:
                header = recv_exact(conn, 20)
                if len(header) < 20:
                    return
                length = struct.unpack("!H", header[2:4])[0]
                rest = recv_exact(conn, length) if length else b""
                req = parse(header + rest)
                if req is None:
                    return
                cookie, tid, _, _ = req
                conn.sendall(response(cookie, tid, client[:2], None))
        except OSError:
            pass
        finally:
            conn.close()

    for local in socks:
        threading.Thread(target=udp_loop, args=(local,), daemon=True).start()
        threading.Thread(target=tcp_loop, args=(local,), daemon=True).start()


if __name__ == "__main__":
    # usage: stun_server.py v4ip1,v4ip2 [v6ip1,v6ip2]
    serve(sys.argv[1].split(","), [3478, 3479])
    if len(sys.argv) > 2:
        serve(sys.argv[2].split(","), [3478, 3479])
    print("stun server ready", flush=True)
    threading.Event().wait()
