#!/usr/bin/env python3
"""
Stress test for strfry's slow-client / disconnect paths. Meant to be run
against a relay built with ASan (see test/asan/run.sh).

It mixes several kinds of clients, each running in its own thread and
reconnecting forever until --duration elapses:

  slow     REQ for a huge result set, never reads (tiny SO_RCVBUF) and keeps
           sending PING frames so its fd is readable in every epoll batch.
           With a small relay.maxPendingOutboundBytes this triggers the
           "Slow client" terminate() from the uS::Async callback while the
           socket still has a stale event in the same batch (double teardown).
  closer   REQ for a huge result set, waits until the relay has queued a lot
           of data, sends a CLOSE frame and only then starts draining.  uWS
           close() calls onDisconnection (Connection deleted) and keeps
           draining the queue afterwards, invoking the send-completion
           callback with a live ws (use-after-free of the Connection).
  pingto   REQ for a huge result set and then goes silent (no reads, no
           writes) so the relay's auto ping timeout terminates it.
  reader   well-behaved client: REQ, read until EOSE, CLOSE, disconnect.
  abrupt   REQ then RST the TCP connection without any websocket close.

Only the Python standard library is used.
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


def bump(name):
    with counters_lock:
        counters[name] = counters.get(name, 0) + 1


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


def connect(host, port, rcvbuf=None):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if rcvbuf:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    s.settimeout(10)
    s.connect((host, port))
    key = base64.b64encode(os.urandom(16)).decode()
    req = (
        f"GET / HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\n"
        f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
        f"Sec-WebSocket-Version: 13\r\n\r\n"
    )
    s.sendall(req.encode())
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = s.recv(4096)
        if not chunk:
            raise ConnectionError("handshake EOF")
        buf += chunk
    if b" 101 " not in buf.split(b"\r\n", 1)[0]:
        raise ConnectionError("handshake failed")
    return s, buf.split(b"\r\n\r\n", 1)[1]


def big_req(subid, limit):
    return frame(0x1, json.dumps(["REQ", subid, {"kinds": [1], "limit": limit}]))


def drain(s, until=None, max_time=5.0):
    s.settimeout(0.5)
    data = b""
    t0 = time.time()
    while time.time() - t0 < max_time:
        try:
            c = s.recv(65536)
        except socket.timeout:
            continue
        except OSError:
            return data
        if not c:
            return data
        data += c[-256:]
        if until and until in data:
            return data
        data = data[-1024:]
    return data


def client_slow(a):
    s, _ = connect(a.host, a.port, rcvbuf=4096)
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
            bump("slow_killed_by_server")
            break
        time.sleep(random.uniform(0, 0.01))
    s.close()


def client_closer(a):
    s, _ = connect(a.host, a.port, rcvbuf=4096)
    for i in range(random.randint(1, 3)):
        s.sendall(big_req(f"close{i}", a.limit))
    # let the relay's outbound queue fill up
    time.sleep(random.uniform(0.05, 1.0))
    try:
        s.sendall(frame(0x8, struct.pack("!H", 1000) + b"bye"))
    except OSError:
        s.close()
        return
    # now drain everything that was queued before (and after) the CLOSE
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
    drain(s, max_time=random.uniform(0.5, 6.0))
    bump("closer_done")
    s.close()


def client_pingto(a):
    s, _ = connect(a.host, a.port, rcvbuf=4096)
    s.sendall(big_req("pingto", a.limit))
    # silent: never read, never write -> auto ping timeout
    t_end = time.time() + a.ping_wait
    while time.time() < t_end and time.time() < stop_at:
        time.sleep(0.2)
    bump("pingto_done")
    s.close()


def client_reader(a):
    s, _ = connect(a.host, a.port)
    s.sendall(frame(0x1, json.dumps(["REQ", "r", {"kinds": [1], "limit": random.randint(1, 500)}])))
    drain(s, until=b'"EOSE"', max_time=10)
    s.sendall(frame(0x1, json.dumps(["CLOSE", "r"])))
    s.sendall(frame(0x8, struct.pack("!H", 1000)))
    drain(s, max_time=1)
    bump("reader_done")
    s.close()


def client_abrupt(a):
    s, _ = connect(a.host, a.port, rcvbuf=4096)
    s.sendall(big_req("abrupt", a.limit))
    time.sleep(random.uniform(0, 0.5))
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    s.close()
    bump("abrupt_done")


KINDS = {
    "slow": client_slow,
    "closer": client_closer,
    "pingto": client_pingto,
    "reader": client_reader,
    "abrupt": client_abrupt,
}


def worker(kind, a):
    fn = KINDS[kind]
    while time.time() < stop_at:
        try:
            fn(a)
        except (OSError, ConnectionError):
            bump(f"{kind}_error")
            time.sleep(0.05)


def main():
    global stop_at
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=40560)
    p.add_argument("--duration", type=float, default=60)
    p.add_argument("--limit", type=int, default=100000)
    p.add_argument("--ping-wait", type=float, default=8)
    p.add_argument("--mix", default="slow=20,closer=20,pingto=4,reader=4,abrupt=4",
                   help="comma separated kind=threads")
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
        time.sleep(5)
        print(f"[stress] {int(stop_at - time.time())}s left: {dict(sorted(counters.items()))}", flush=True)
    for t in threads:
        t.join(timeout=15)
    print(f"[stress] final: {dict(sorted(counters.items()))}", flush=True)


if __name__ == "__main__":
    sys.exit(main())
