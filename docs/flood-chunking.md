# Write floods: smaller writer commits, fan-out in timeslices

During a flood of new ephemeral events (about 10,000 EVENT/s from thousands of
addresses), every client of the relay stalled for 13–26 s at a time, and for
minutes with many subscribers. This change makes the work smaller and fairer so
that the websocket thread keeps serving reads, pings, OK, EOSE and new REQs
while a burst is being written and delivered. It is a performance change only:
it adds no rate limit and drops no event.

## What was slow

Measured with the flood harness in `bench/flood/` (see "Measurements" below).
Docker on the test machine is rootless, so `perf` is not available; profiles are
gdb stack samples of the running relay (`FLOOD_PERF`, `pmp-summary.py`).

**The websocket thread was busy, not blocked.** It is the only thread that
sends to clients. With 40 subscribers its CPU time equalled the wall time of the
run (181 s of 180 s at 10,000/s, 178 s of 179 s at 2,600/s). Of 25 stack samples
taken during the flood, 21 (84 %) were in zlib `deflate` called from
`uWS::Hub::deflate`, 3 in `send()`, 1 in `recv()`. permessage-deflate with a
sliding window compresses every event once per subscriber; a 400-byte event
costs about 15 µs of level-1 deflate (a fresh, non-sliding stream about 21 µs,
because uWS resets zlib per message). 40 subscribers × a few thousand events/s
is more than one core can deflate.

**The batches were huge.** The writer took its whole queue with `pop_all()`,
ran the write-policy plugin over all of it and only then committed one
transaction (up to 45,000 inserts logged in one second). The reqMonitors then
handed the websocket thread one message per new event, and it delivered all of
them in one callback: for a 15,000-event commit and 40 subscribers that is
600,000 deflate+send calls before the thread looks at any socket again. The OKs
for those events also waited for the whole backlog.

**The writer was slower than it had to be.** The writer is serial: one plugin
round trip per event. Of 36 samples of the writer thread during a flood, 11 were
waiting for the plugin's answer, 7 were parsing the event's JSON again only to
embed it in the plugin request (`tao::json::from_string` in `runWriter`), 5 were
parsing the plugin's one-line answer, 2 serialising the request. The harness
plugin measured 252–267 µs per event on the strfry side of the pipe and 47–51 µs
inside the plugin.

## What changed

| | setting (default) | effect |
|---|---|---|
| writer commits | `relay.writer.maxBatchEvents` (1000), `relay.writer.maxBatchMilliseconds` (100) | A backlog is committed in pieces: after at most this many accepted events, or this long after the first of them, the writer commits, sends their OKs and goes on with the rest of its queue. 0 disables either limit. |
| fan-out timeslices | `relay.fanoutTimesliceMicroseconds` (5000) | New events for subscribers are queued on the websocket thread and delivered after every other queued message, for at most this long per turn of the event loop. Then the loop serves the sockets and comes back for the rest. 0 = no limit. |
| shared compression | none (applies when `relay.compression.slidingWindow = false`, or a client asks for `server_no_context_takeover`) | Such a connection's messages may only refer to their own bytes, so each new event is deflated once and shared by all its recipients. Each recipient's `["EVENT","<subId>",` goes in front as an uncompressed (stored) deflate block. Connections with a sliding window keep their own compressor. |
| plugin request | none | The writer builds the plugin request around the event's normalised JSON instead of parsing and re-serialising it. The plugin receives byte-identical lines. |

`strfry_fanout_backlog` (Prometheus) reports how many deliveries to subscribers
are waiting on the websocket thread.

### What stays the same

* **Which events a subscription gets, and in which order.** Live events of a
  subscription keep their order. Its stored events and EOSE are ordinary sends
  that reach the websocket thread before the reqMonitor can produce live events
  for it, and ordinary sends are still handled first and in order.
* **Restricted kinds (NIP-42, privileged readers).** The reqMonitor decides the
  recipients of every restricted event before it reaches the websocket thread,
  exactly as before; the websocket thread only delivers to that list.
* **CLOSE and REQ replacement.** Whether a subscription generation still wants
  output is checked when the event is actually sent. A CLOSE (or a REQ that
  reuses the subId) that the client sent while its deliveries were queued now
  also stops the events queued before it; before, those were still sent. This
  is the only visible difference, and it only drops events the client has
  already said it no longer wants.
* **Writes.** Each piece of a backlog is written exactly as a smaller batch
  would be without a backlog: `writeEvents` still orders by `created_at` and
  dedups within the piece, and later pieces see the earlier ones in the DB.
  Rejected events still get their OK as soon as the plugin answers. One
  nuance: if an older replaceable event (or the target of a deletion) arrives
  in the same backlog as its replacement (or the kind 5), but they end up in
  different pieces, the later one gets `replaced:`/`deleted:` instead of being
  written and removed in the same transaction. The DB ends up the same, and
  this is what already happened when such a pair arrived in two separate
  batches.
* **The plugin protocol.** One request, one answer, in order, as before. The
  answer's `id` is compared with the id string the client sent (which may be
  upper-case or have a `0x` prefix), as before.
* **Counters.** `nostr_relay_messages_total{verb="EVENT"}` now counts the
  live events actually handed to a connection (it used to also count those for
  a connection that had just gone away).

Tests: `test/tests/fanoutChunkingTest.js` (a burst with
`maxBatchEvents = 7` and a 1 µs timeslice, with and without a sliding window:
every subscriber gets every event once and in order, an authenticated DM
recipient gets exactly its DMs, an unauthenticated restricted REQ is closed,
every EVENT gets OK, a REQ during the burst is answered),
`make test-shareddeflate` (the shared payloads inflate to the original message
for clients that keep or reset their window), `make test-pluginrequest` (the
new request builder matches the old one byte for byte). The existing write,
restricted-read, privileged-reader, restricted COUNT/negentropy and REQ-limit
tests pass. A relay run with a plugin that records its input gave identical
request lines before and after.

## Measurements

One machine (32 cores) ran strfry with the write-policy plugin and Redis in
containers, and the load generator. Events are kind 20001, signed with
synthetic keys: per second, `normal` events from 10,000 keys that stay under the
policy's rate limit (accepted) and `hot` events from 100 keys that hit it
(rejected). 2,600/s = 1,200 accepted + 1,400 rejected; 10,000/s = 4,500 + 5,500.
Each flood lasts 60 s; publishers then wait at most 120 s for their OKs.
Subscribers use permessage-deflate and REQ kind 20001. A probe sends a REQ that
matches nothing every 200 ms and times its EOSE; 3 s or more is a stall, and
consecutive stalled probes count as one episode. The load generator shares the
machine, so absolute numbers are for this machine. Two runs per condition
(ranges), one where marked. `slidingWindow = true` (the default) unless marked.
"After" is the branch before the two review fixes, which only change how the
plugin's answer id is checked.

"Answered" is the share of the 600,000 (or 156,000) EVENTs that got an OK
before the publishers stopped waiting. "Largest commit" is the most `Inserted
event` lines logged in one second. CPU is seconds of CPU time over the whole run
(flood + drain): the websocket thread, the writer thread, and the whole
container (strfry and the plugin).

### 2,600 EVENT/s

| subscribers | build | max probe | stall episodes | OK p50 | answered | largest commit | CPU ws / writer / all |
|---:|---|---:|---:|---:|---:|---:|---|
| 0 | before | 10–13 ms | 0 | 0.17–0.34 s | 100 % | 2,900–3,000 | 10 / 41 / 127–130 s |
| 0 | after | 12–14 ms | 0 | 0.03 s | 100 % | 2,900–3,200 | 11 / 28 / 122–123 s |
| 40 | before | **100–102 s** | 2–3 | 59–72 s | 100 % (after 169–179 s) | 14,500–22,300 | **169–179** / 40 / 264–278 s |
| 40 | after | **19–24 ms** | **0** | 0.04 s | 100 % (after 60 s) | 2,800–3,400 | 61 / 27 / 159 s |
| 40, no sliding window (1 run) | before | 67 s | 1 | 40 s | 100 % (after 126 s) | 17,900 | 126 / 41 / 223 s |
| 40, no sliding window (1 run) | after | 20 ms | 0 | 0.06 s | 100 % (after 60 s) | 2,700 | 53 / 28 / 154 s |

### 10,000 EVENT/s

| subscribers | build | max probe | stall episodes | OK p50 | answered | writer events/s | largest commit | CPU ws / writer / all |
|---:|---|---:|---:|---:|---:|---:|---:|---|
| 0 | before | 28–37 ms | 0 | 44–49 s | 58–65 % | 2,930–3,130 | 32,000–44,800 | 29–30 / 129–130 / 365–368 s |
| 0 | after | 21–51 ms | 0 | 37 s | **100 %** (after 134–136 s) | **4,410–4,480** | 5,400–5,600 | 29–30 / 79–80 / 318–322 s |
| 40 | before | **120–123 s** | 1 (whole run) | 90 s | 31–32 % | 1,380–1,450 | 18,700–19,800 | **181** / 63–65 / 331–334 s |
| 40 | after | **30–291 ms** | **0** | 41 s | **100 %** (after 144 s) | 4,140–4,170 | 4,900 | 145–146 / 83–84 / 455–459 s |
| 40, no sliding window (1 run) | before | 133 s | 1 | 89 s | 42 % | 1,630 | 21,000 | 181 / 81 / 381 s |
| 40, no sliding window (1 run) | after | 165 ms | 0 | 54 s | 100 % (after 178 s) | 3,370 | 4,500 | 170 / 98 / 523 s |

"Writer events/s" is events through the plugin per second while the writer was
busy (accepted and rejected). At 10,000/s the offer is more than twice what one
writer with a plugin round trip per event can do, before and after; the OK
latency there is the queue in front of the writer and grows for as long as the
flood lasts. That is a capacity limit of a serial writer with a synchronous
plugin, not something this change removes.

### Delivery to subscribers

The runs above stop counting deliveries when the publishers stop. These runs
(one each, 40 subscribers) keep the subscribers connected until 5 s pass
without an event, and sample the lag of each delivery: arrival time minus the
time the event was scheduled to be sent.

| offer | build | window | max probe | deliveries | lag p50 / p99 / max | last delivery |
|---|---|---|---:|---:|---|---:|
| 2,600/s | before | sliding | 91 s | 3.68 M | 53 / 99 / 102 s | 158 s |
| 2,600/s | after | sliding | 18 ms | 3.28 M | 56 / 88 / 89 s | 150 s |
| 2,600/s | after | none | 207 ms | 3.28 M | **1.8 / 5.7 / 5.9 s** | 60 s |
| 10,000/s | before | sliding | 133 s | 7.60 M | 153 / 294 / 297 s | 332 s |
| 10,000/s | after | sliding | 36 ms | 8.06 M | 173 / 317 / 319 s | 360 s |
| 10,000/s | after | none | 169 ms | 12.00 M | 78 / 142 / 144 s | 203 s |

(Deliveries differ between builds because the policy's per-minute rate limit
lets a different number of `hot` events through when the writer is slower.)

With a sliding window, the websocket thread needs about as long to deliver a
burst after the change as before: the per-subscriber deflate is the same work,
and it is the limit. What changes is that the relay stays responsive meanwhile
(probes, OKs, new REQs) instead of freezing for the whole time. Without a
sliding window, the shared compression makes the same delivery several times
cheaper: at 2,600/s the 40 subscribers keep up (lag under 6 s, everything
delivered when the flood ends), and at 10,000/s the backlog is less than half
as long.

### Final head, re-measured

The head with the review fixes, built the same way, one run each, 40
subscribers kept connected until delivery ends. "Before" is the base branch.

| offer | build | window | max probe | stall episodes | OK p50 | lag p50 / p99 | CPU ws / writer / all | RSS at end |
|---|---|---|---:|---:|---:|---|---|---:|
| 2,600/s | before | sliding | 124 s | 2 | 76 s | 65 / 114 s | 175 / 40 / 274 s | 529 MB |
| 2,600/s | after | sliding | **20 ms** | **0** | **0.05 s** | 66 / 114 s | 174 / 27 / 273 s | 365 MB |
| 2,600/s | after | none | 23 ms | 0 | 0.07 s | **1.9 / 5.8 s** | **52** / 29 / 153 s | 140 MB |
| 10,000/s | before | sliding | 147 s | 1 | 88 s | 118 / 232 s | 260 / 76 / 458 s | 725 MB |
| 10,000/s | after | sliding | **92 ms** | **0** | 48 s | 181 / 323 s | 353 / 96 / 698 s | 1.9 GB |

At 10,000/s the fixed relay takes in about 3.5 times as many events
(1,833 accepted/s against 526) and so has more to deliver. With a sliding window
that backlog waits in memory for the websocket thread, which is why the end RSS
is higher there (see the limits below).

### Bandwidth: sliding window on and off

Bytes each subscriber received on the wire (WebSocket frames after
permessage-deflate, as counted on the client's socket), with `slidingWindow`
`true` and `false` on the same build.

**Ordinary traffic.** 2,000 stored events from 300 authors, then 120 s of new
events at 10/s: kind 1 (short Japanese notes) 60 %, kind 7 25 %, kind 6 10 %
(with the reposted event as content), kind 0 5 %. 200 subscribers, each with
three REQs: a timeline (kinds 1, 6, 7, limit 100), a home feed (20 authors,
limit 50) and profiles (kind 0 of 5 authors). No write policy plugin.

| per subscriber | text | sliding | none | none / sliding |
|---|---:|---:|---:|---:|
| initial REQs (stored events) | 75.6 kB | 33.1 kB | 54.3 kB | 1.64 |
| 120 s of new events (1,539 deliveries) | 751.7 kB | 278.3 kB | 540.8 kB | **1.94** |
| new events, per hour | 22.5 MB | 8.3 MB | 16.2 MB | 1.94 |

| server | sliding | none |
|---|---:|---:|
| RSS for 200 connections | 43.5 MB (**217 kB each**) | 1.8 MB (**9 kB each**) |
| CPU, websocket thread / all | 21.9 / 31.0 s | 9.1 / 18.6 s |
| delivery lag p50 / p99 / max | 112 / 146 / 166 ms | 112 / 136 / 148 ms |

The lag is the ReqMonitor's 100 ms batching in both cases. Short events
compressed on their own gain little; a sliding window lets each event refer to
the ones before it on that connection, which roughly halves the bytes.

**2,600/s ephemeral flood** (the runs above, 40 subscribers):

| per subscriber | text | sliding | none | none / sliding |
|---|---:|---:|---:|---:|
| whole flood | 32.7 MB | 16.2 MB | 23.7 MB | **1.46** |

Summary: without a sliding window, ordinary traffic costs about twice the
bytes per subscriber, and a flood about 1.5 times. In return each connection
needs about 24 times less memory (the per-connection deflate state is gone), the
websocket thread uses less than half the CPU for ordinary traffic, and under a
flood subscribers get events within seconds instead of minutes.

## Operating notes

* The defaults need no tuning. `maxBatchEvents` and `maxBatchMilliseconds` only
  matter when the writer is behind; without a backlog every commit is already
  smaller. Smaller pieces cost a few more LMDB commits per second.
* `relay.compression.slidingWindow = false` is now the cheap setting for
  delivery to many subscribers: one deflate per event instead of one per
  subscriber. It costs bandwidth, because each message is compressed on its
  own (the relay logs each connection's compression ratio on disconnect).
  It needs a restart.
* `strfry_fanout_backlog` above zero for long means the websocket thread cannot
  deliver as fast as events arrive (see the limits below).

## Limits and risks

* **Delivery to subscribers can still fall behind.** The websocket thread is
  one core. When new events × subscribers need more deflate than that, the
  backlog grows in memory (the queued events and their recipient lists) and
  subscribers receive events late; nothing is dropped and nothing bounds it.
  What changes is that the rest of the relay keeps working meanwhile, and
  that it now accepts more events during a flood, so with a sliding window the
  backlog can be larger than before (1.9 GB RSS at the end of a 60 s
  10,000/s flood with 40 subscribers, against 0.7 GB before). A cap or
  a policy for very late deliveries would be a behaviour change and is not part
  of this.
* **CLOSE during a backlog** stops queued deliveries for that subscription (see
  above).
* **Shared compression** sends a stored block followed by a compressed block in
  one message. That is valid permessage-deflate (RFC 7692) and is tested
  against zlib with and without client context takeover, but it is a framing
  that clients had not seen from this relay before. The uncompressed
  `["EVENT","<subId>",` makes each message 20–80 bytes larger than compressing
  it whole. It is only used with
  `slidingWindow = false` or for clients that ask for
  `server_no_context_takeover`.
* The writer's throughput with a plugin is still one round trip per event.
  Pipelining requests to the plugin would raise it further, but plugins that
  answer out of order would then need matching by id; that is a protocol
  change and is not done here.
