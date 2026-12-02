#!/usr/bin/env python3
"""
Stress test for strfry's slow-client / disconnect paths. Meant to be run
against a relay built with ASan (see test/asan/run.sh).

It mixes several kinds of clients, each running in its own thread and
reconnecting until --duration elapses. Each kind counts the outcome it was
meant to provoke; --require makes the run fail (exit 1) unless those
counters reached a minimum, so a run that never exercised a path can't pass.

  slow     REQ for a huge result set, never reads (tiny SO_RCVBUF) and keeps
           sending PING frames so its fd is readable in every epoll batch.
           With a small relay.maxPendingOutboundBytes this triggers the
           "Slow client" terminate (counts slow_killed when the relay drops it).
  closer   REQ for a huge result set, waits until the relay has queued a lot
           of data, sends a CLOSE frame and only then drains. Counts closer_ok
           only when the relay's CLOSE reply arrives (after all queued data),
           closer_killed if the connection was dropped instead.
  pingto   REQ for a huge result set and then goes silent, so the relay's auto
           ping timeout terminates it. Counts pingto_ok when, on draining, the
           connection turns out to have been closed by the relay.
  reader   well-behaved client: REQ, read until EOSE, CLOSE, wait for the
           CLOSE reply (reader_ok).
  abrupt   REQ then RST the TCP connection without any websocket close.
  idle     long-lived connection: small REQ, then stays open until the end,
           reading everything and answering pings (idle_ok on a clean end).

Clients offer permessage-deflate with probability --deflate (frame headers
are parsed but payloads are never decompressed; control frames are never
compressed). Only the Python standard library is used.
"""

import argparse
import base64
import json
import os
import random
import socket
import struct
import sys
import threading
import time

stop_at = 0.0
counters = {}
counters_lock = threading.Lock()


def bump(name, n=1):
    with counters_lock:
        counters[name] = counters.get(name, 0) + n


def frame(opcode, payload=b""):
    if isinstance(payload, str):
        payload = payload.encode()
    hdr = bytearray([0x80 | opcode])
    n = len(payload)
    if n < 126:
        hdr.append(0x80 | n)
    elif n < 65536:
        hdr.append(0x80 | 126)
        hdr += struct.pack("!H", n)
    else:
        hdr.append(0x80 | 127)
        hdr += struct.pack("!Q", n)
    mask = os.urandom(4)
    hdr += mask
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    return bytes(hdr) + masked


class FrameReader:
    """Incremental parser for server->client frames. Keeps only the payloads
    of control frames and of small text frames (to spot EOSE)."""

    def __init__(self):
        self.buf = b""
        self.skip = 0        # payload bytes still to skip of the current frame
        self.closed = False  # got a CLOSE frame
        self.eose = False
        self.pings = []

    def feed(self, data):
        # Skip the bulk of big data frames straight out of `data`, without
        # copying: closers drain tens of MB per connection.
        if self.skip and not self.buf:
            if self.skip >= len(data):
                self.skip -= len(data)
                return
            data = data[self.skip:]
            self.skip = 0
        self.buf += data
        pos = 0
        buf = self.buf
        while True:
            if self.skip:
                n = min(self.skip, len(buf) - pos)
                pos += n
                self.skip -= n
                if self.skip:
                    break
            if len(buf) - pos < 2:
                break
            b0, b1 = buf[pos], buf[pos + 1]
            op, n, off = b0 & 0x0F, b1 & 0x7F, 2
            if n == 126:
                if len(buf) - pos < 4:
                    break
                n, off = struct.unpack_from("!H", buf, pos + 2)[0], 4
            elif n == 127:
                if len(buf) - pos < 10:
                    break
                n, off = struct.unpack_from("!Q", buf, pos + 2)[0], 10
            keep = op >= 0x8 or (op == 0x1 and not (b0 & 0x40) and n <= 4096)
            if keep:
                if len(buf) - pos < off + n:
                    break
                payload = buf[pos + off:pos + off + n]
                pos += off + n
                if op == 0x8:
                    self.closed = True
                elif op == 0x9:
                    self.pings.append(payload)
                elif op == 0x1 and payload.startswith(b'["EOSE"'):
                    self.eose = True
            else:
                pos += off
                self.skip = n
        self.buf = buf[pos:]


def connect(a, rcvbuf=None, deflate=None):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.settimeout(10)
    s.connect((a.host, a.port))
    if deflate is None:
        deflate = random.random() < a.deflate
    key = base64.b64encode(os.urandom(16)).decode()
    ext = "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n" if deflate else ""
    req = (
        f"GET / HTTP/1.1\r\nHost: {a.host}:{a.port}\r\nUpgrade: websocket\r\n"
        f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
        f"Sec-WebSocket-Version: 13\r\n{ext}\r\n"
    )
    s.sendall(req.encode())
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = s.recv(4096)
        if not chunk:
            raise ConnectionError("handshake EOF")
        buf += chunk
    head, rest = buf.split(b"\r\n\r\n", 1)
    if b" 101 " not in head.split(b"\r\n", 1)[0]:
        raise ConnectionError("handshake failed")
    if b"permessage-deflate" in head:
        bump("deflate_negotiated")
    fr = FrameReader()
    fr.feed(rest)
    return s, fr


def big_req(subid, limit):
    return frame(0x1, json.dumps(["REQ", subid, {"kinds": [1], "limit": limit}]))


def drain(s, fr, until=lambda fr: False, max_time=5.0):
    """Read until `until(fr)`, EOF/error or max_time. Returns 'until', 'eof' or 'timeout'."""
    s.settimeout(0.5)
    t0 = time.time()
    while time.time() - t0 < max_time:
        try:
            c = s.recv(1 << 20)
        except socket.timeout:
            continue
        except OSError:
            return "eof"
        if not c:
            return "eof"
        fr.feed(c)
        if until(fr):
            return "until"
    return "timeout"


def client_slow(a):
    s, _ = connect(a, rcvbuf=4096)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
    for i in range(random.randint(1, 3)):
        s.sendall(big_req(f"slow{i}", a.limit))
    s.settimeout(0.2)
    t_end = time.time() + random.uniform(0.5, 4.0)
    while time.time() < t_end and time.time() < stop_at:
        try:
            s.send(frame(0x9, b"x" * random.randint(0, 20)))
        except (socket.timeout, BlockingIOError):
            pass
        except OSError:
            bump("slow_killed")
            break
        time.sleep(random.uniform(0, 0.01))
    s.close()


def client_closer(a):
    s, fr = connect(a, rcvbuf=4096)
    for i in range(random.randint(1, 3)):
        s.sendall(big_req(f"close{i}", a.limit))
    time.sleep(random.uniform(0.05, 1.0))  # let the relay's outbound queue fill up
    try:
        s.sendall(frame(0x8, struct.pack("!H", 1000) + b"bye"))
    except OSError:
        bump("closer_killed")
        s.close()
        return
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
    r = drain(s, fr, until=lambda fr: fr.closed, max_time=20)
    bump("closer_ok" if r == "until" else f"closer_{r}")
    s.close()


def client_pingto(a):
    s, fr = connect(a, rcvbuf=4096)
    s.sendall(big_req("pingto", a.limit))
    t_end = time.time() + a.ping_wait  # silent: never read, never write
    while time.time() < t_end and time.time() < stop_at:
        time.sleep(0.2)
    if time.time() >= stop_at:
        s.close()
        return
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
    r = drain(s, fr, max_time=20)
    bump("pingto_ok" if r == "eof" else "pingto_still_open")
    s.close()


def client_reader(a):
    s, fr = connect(a, deflate=False)
    s.sendall(frame(0x1, json.dumps(["REQ", "r", {"kinds": [1], "limit": random.randint(1, 500)}])))
    if drain(s, fr, until=lambda fr: fr.eose, max_time=20) != "until":
        bump("reader_no_eose")
        s.close()
        return
    s.sendall(frame(0x1, json.dumps(["CLOSE", "r"])))
    s.sendall(frame(0x8, struct.pack("!H", 1000)))
    r = drain(s, fr, until=lambda fr: fr.closed, max_time=5)
    bump("reader_ok" if r == "until" else f"reader_{r}")
    s.close()


def client_abrupt(a):
    s, _ = connect(a, rcvbuf=4096)
    s.sendall(big_req("abrupt", a.limit))
    time.sleep(random.uniform(0, 0.5))
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    s.close()
    bump("abrupt_done")


def client_idle(a):
    s, fr = connect(a)
    s.sendall(frame(0x1, json.dumps(["REQ", "live", {"kinds": [1], "limit": 5}])))
    bump("idle_connected")
    while time.time() < stop_at:
        r = drain(s, fr, until=lambda fr: bool(fr.pings), max_time=min(0.5, max(0.1, stop_at - time.time())))
        while fr.pings:
            s.sendall(frame(0xA, fr.pings.pop()))
        if r == "eof" or fr.closed:
            bump("idle_dropped")
            s.close()
            return
    try:
        s.sendall(frame(0x8, struct.pack("!H", 1000)))
    except OSError:
        pass
    bump("idle_ok")
    s.close()


KINDS = {
    "slow": client_slow,
    "closer": client_closer,
    "pingto": client_pingto,
    "reader": client_reader,
    "abrupt": client_abrupt,
    "idle": client_idle,
}


def worker(kind, a):
    fn = KINDS[kind]
    while time.time() < stop_at:
        try:
            fn(a)
        except (OSError, ConnectionError):
            bump(f"{kind}_error")
            time.sleep(0.05)
        if a.once:
            break
        if kind == "idle":
            time.sleep(0.5)  # long-lived: only returns early if dropped


def main():
    global stop_at
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=40560)
    p.add_argument("--duration", type=float, default=60)
    p.add_argument("--limit", type=int, default=100000)
    p.add_argument("--ping-wait", type=float, default=13)
    p.add_argument("--deflate", type=float, default=0.5, help="probability of offering permessage-deflate")
    p.add_argument("--mix", default="slow=20,closer=20,pingto=4,reader=4,abrupt=4",
                   help="comma separated kind=threads")
    p.add_argument("--once", action="store_true", help="each thread runs its client once, no reconnect")
    p.add_argument("--require", default="",
                   help="comma separated counter=min; exit 1 if any is not reached")
    a = p.parse_args()
    stop_at = time.time() + a.duration
    threads = []
    for item in a.mix.split(","):
        kind, n = item.split("=")
        for _ in range(int(n)):
            t = threading.Thread(target=worker, args=(kind, a), daemon=True)
            t.start()
            threads.append(t)
    while time.time() < stop_at:
        time.sleep(min(10, max(0.1, stop_at - time.time())))
        print(f"[stress] {max(0, int(stop_at - time.time()))}s left: {dict(sorted(counters.items()))}", flush=True)
    for t in threads:
        t.join(timeout=30)
    print(f"[stress] final: {dict(sorted(counters.items()))}", flush=True)

    missing = []
    for item in filter(None, a.require.split(",")):
        k, n = item.split("=")
        if counters.get(k, 0) < int(n):
            missing.append(f"{k}={counters.get(k, 0)}<{n}")
    if missing:
        print(f"[stress] REQUIREMENTS NOT MET: {', '.join(missing)}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
