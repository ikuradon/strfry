#!/usr/bin/env python3
"""Print one line per run: bench/flood/table.py <run dir>..."""
import json, sys, os
print(f"{'run':34s} {'acc/s':>6s} {'rej/s':>6s} {'drain':>6s} {'pend':>7s} {'okP50':>7s} {'probeMax':>8s} {'stall':>5s} {'>3s':>5s} {'subGap':>7s} {'deliv':>9s} {'maxIns/s':>8s} {'WS cpu':>7s} {'Wr cpu':>7s} {'Ing cpu':>7s} {'cont':>7s} {'lagP50':>7s} {'lagP99':>7s} {'lagMax':>7s} {'lastEv':>6s}")
for d in sys.argv[1:]:
    p = os.path.join(d, "summary.json")
    if not os.path.exists(p): continue
    s = json.load(open(p)); w = s["writer"]; st = s["stalls"]; c = s.get("cpuSeconds", {})
    print(f"{os.path.basename(d):34s} {w['acceptsPerSec']:6d} {w['rejectsPerSec']:6d} {w['drainSeconds']:6.1f} {s['send']['pendingAtEnd']:7d} {str(s['okLatencyMs']['p50']):>7s} {st['probeMaxMs']:8d} {st['episodes']:5d} {st['probeOver3s']:5d} {st['subscriberMaxGapMs']:7d} {s['delivered']:9d} {w['maxInsertedInOneSecond']:8d} {c.get('Websocket',0):7.1f} {c.get('Writer',0):7.1f} {c.get('Ingester',0):7.1f} {c.get('container (strfry + plugin)',0):7.1f} {str((st.get('subscriberLagMs') or {}).get('p50')):>7s} {str((st.get('subscriberLagMs') or {}).get('p99')):>7s} {str((st.get('subscriberLagMs') or {}).get('max')):>7s} {str(st.get('subscriberLastEventSeconds')):>6s}")
