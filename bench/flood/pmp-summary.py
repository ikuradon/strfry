#!/usr/bin/env python3
"""Summarize pmp.sh output: per thread role, histogram of what the thread was doing.
   pmp-summary.py <stacks.txt> [role substring (default runWebsocket)]"""
import re, sys, collections
path = sys.argv[1]
role = sys.argv[2] if len(sys.argv) > 2 else "runWebsocket"
samples = open(path).read().split("=== SAMPLE")[1:]
cats = collections.Counter(); leaf = collections.Counter(); ours = collections.Counter(); n = 0
RULES = [
    ("idle: epoll_wait", ["epoll_wait"]),
    ("idle: wait", ["pthread_cond", "futex_wait", "__futex"]),
    ("deflate", ["deflate", "Hub::deflate"]),
    ("inflate", ["inflate"]),
    ("send() syscall", [" send (", "__libc_send", "in send ", "__send"]),
    ("recv/read syscall", ["recv", " read ("]),
    ("eventfd write (hubTrigger)", ["Async::send", "write ("]),
    ("setsockopt/cork", ["setsockopt"]),
    ("logging", ["loguru", "fflush", "fwrite", "vfprintf"]),
    ("malloc/free", ["malloc", "free", "operator new", "operator delete", "_int_"]),
    ("prometheus", ["PrometheusMetrics"]),
]
for s in samples:
    for t in re.split(r"\n(?=Thread )", s):
        if role not in t: continue
        frames = [l for l in t.split("\n") if l.startswith("#")]
        n += 1
        body = "\n".join(frames[:12])
        c = "other"
        for name, keys in RULES:
            if any(k in body for k in keys): c = name; break
        top = "async" if "asyncCb" in t or "Async" in t else ("onMessage" if "onMessage" in t else ("timer" if "Timer" in t else "loop"))
        cats[(top, c)] += 1
        f0 = re.sub(r"^#\d+\s+(0x[0-9a-f]+ in )?", "", frames[0])[:110] if frames else "?"
        leaf[f0] += 1
        # innermost frame in strfry's own code (src/...), and what it called
        for k, fr in enumerate(frames):
            m = re.search(r" in (.+?) \(.* at (src/[^:]+:\d+)", fr) or re.search(r"^#\d+\s+(\S+) \(.* at (src/[^:]+:\d+)", fr)
            if m:
                callee = re.sub(r"^#\d+\s+(0x[0-9a-f]+ in )?", "", frames[k-1])[:60] if k else "-"
                ours[f"{m.group(2):40s} <- {callee}"] += 1
                break
print(f"{n} samples of threads containing {role!r}")
for (top, c), k in cats.most_common(): print(f"{k*100/n:5.1f}%  {top:10s} {c}")
print("\nleaf frames:")
for f, k in leaf.most_common(15): print(f"{k:4d}  {f}")
print("\ninnermost strfry source line (and the frame it called):")
for f, k in ours.most_common(25): print(f"{k:4d}  {f}")
