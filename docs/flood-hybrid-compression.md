# Sliding window normally, shared compression during a flood

`relay.compression.floodSharedDeflate` (default `false`) keeps each connection's
sliding window for ordinary traffic and switches to one shared compressed copy
per event only while the websocket thread cannot keep up with new events. With
it, ordinary traffic costs the same bandwidth as `slidingWindow = true`, and a
flood is delivered about as fast as with `slidingWindow = false`. Background:
[flood-chunking.md](flood-chunking.md).

## Why this is allowed (RFC 7692)

* `server_no_context_takeover` only *permits* the client to forget the window
  between messages. Without it, the client keeps its LZ77 window, but nothing
  obliges the server to refer to it. A message whose DEFLATE data refers only to
  its own bytes is valid for an inflater with any history. The shared frame is
  such a message: a stored block (BFINAL = 0) with `["EVENT","<subId>",`, then
  the event deflated from a reset stream, sync-flushed, with `00 00 ff ff`
  removed.
* The client appends that message to its window; the server's per-connection
  compressor never saw it. Back-references count distance in bytes, so the next
  message from that compressor would point at the wrong bytes. So after a
  shared frame the connection is marked, and its compressor is
  `deflateReset` before it is used again. After a reset it refers to nothing
  earlier, which is valid whatever the client holds.
* This is not new for clients: uWS already answers a client that did not ask
  for `server_no_context_takeover` without that parameter, and with
  `slidingWindow = false` sends it messages that refer to nothing earlier. Relays
  with `slidingWindow = false` do this to every client today.

### uWebSockets

* uWS compresses inside `send()`, also when the socket is busy and the message
  is queued (`Socket::sendTransformed` transforms before `write` or `enqueue`),
  and `sendPrepared` goes through the same queue. The compressor's state and the
  order on the wire therefore both follow the order of the calls.
* All application messages to a client go through one function (`doSend`),
  where the reset happens. Control frames (ping, pong, close) are never
  compressed.
* The per-connection compressor is a protected member of `uWS::WebSocket`;
  strfry reaches it through a pointer to member formed in a derived class, so
  uWS itself is unchanged. RSV1 is set by `prepareMessage(..., compressed = true)`
  as for the existing shared path.
* uWS never sends `server_max_window_bits`, so clients inflate with a 15-bit
  window, the same as both compressors use. Unchanged.

### Clients

`bench/flood/compat/run.sh` connects one subscriber per implementation to a
relay that switches the mode on and off 8 times (bursts and trickles of
Japanese notes with repeated phrases, plus REQs for stored events on the same
connections in between). Every message must parse; every event must hash to
its id and equal what was published; every live event must arrive exactly once.

| client | compression negotiated | sliding window on the server | result |
|---|---|---|---|
| Chromium 158 (headless) | permessage-deflate | yes | pass |
| Firefox 161 (headless) | permessage-deflate | yes | pass |
| Node 26 built-in `WebSocket` | permessage-deflate | yes | pass |
| Node `ws` 8.18 (nostr-tools in Node) | permessage-deflate | yes | pass |
| Go `coder/websocket` 1.8 (context takeover mode) | permessage-deflate | yes | pass |
| Go `gorilla/websocket` 1.5 | permessage-deflate; server_no_context_takeover | no (unchanged path) | pass |
| Rust `yawc` 0.5 | permessage-deflate | yes | pass |
| Python `websockets` 17.4 | permessage-deflate | yes | pass |

Rust `tungstenite` (and so most Rust nostr libraries) has no permessage-deflate
at all, so it is not affected. Safari could not be tested here; WebKit's
inflater is zlib as well.

The test can fail: a build without the reset (negative control) breaks every
client with a sliding window (corrupted JSON, invalid UTF-8, disconnects), while
gorilla, which has no window, still passes. `test/tests/fanoutChunkingTest.js`
also runs its burst with the option on and fails the same way without the reset.

## When it switches

The websocket thread measures how long one delivery through a connection's own
compressor takes (while it is off) and counts the deliveries queued per window
of `floodHoldMilliseconds`.

* **On** when the fan-out backlog reaches `floodEnterBacklog` *and* the
  deliveries queued so far in the window would take `floodEnterLoadPercent` of
  a window with per-connection compression. The second condition keeps a single
  large batch (one event to very many subscribers) or a moderate load arriving
  in 100 ms batches from switching it on and off every window.
* **Off** at the end of a window in which the deliveries queued would take less
  than `floodExitLoadPercent` of the window, and the backlog is below
  `floodEnterBacklog`. A timer runs this check when the thread is otherwise idle,
  so it switches back after a flood without further traffic.
* Each switch is logged (`Fan-out: sharing compressed events ...` / `Fan-out:
  back to per-connection compression ...`) and shown by the gauge
  `strfry_fanout_shared_compression`.

The estimate errs towards staying on: the measured cost includes the send
itself, all queued deliveries are counted (also those to connections without a
window), and the cost is not measured again while on.

| option | default | meaning |
|---|---|---|
| `relay.compression.floodSharedDeflate` | `false` | enable the switching |
| `relay.compression.floodEnterBacklog` | `10000` | deliveries waiting before it may switch on (0 = never) |
| `relay.compression.floodEnterLoadPercent` | `100` | and the queued deliveries must need this share of a window (0 = backlog alone) |
| `relay.compression.floodExitLoadPercent` | `50` | switch off below this estimated share |
| `relay.compression.floodHoldMilliseconds` | `2000` | window length; shortest time on (1 to 3,600,000) |

All are read at use time (no restart). It has an effect only with
`slidingWindow = true`.

## Measurements

The same harness and machine as in [flood-chunking.md](flood-chunking.md), one
run each, 40 subscribers kept connected until delivery ends. "sliding" and
"none" are `slidingWindow = true` / `false` without this option; "hybrid" is
`slidingWindow = true` with `floodSharedDeflate = true` and the defaults.

| offer | compression | max probe | OK p50 | lag p50 / p99 | last delivery | wire bytes per subscriber | CPU ws / all | RSS at end |
|---|---|---:|---:|---|---:|---:|---|---:|
| 2,600/s | sliding | 20 ms | 0.05 s | 66 / 114 s | 175 s | 16.2 MB | 174 / 273 s | 365 MB |
| 2,600/s | none | 23 ms | 0.07 s | 1.9 / 5.8 s | 60 s | 23.7 MB | 52 / 153 s | 140 MB |
| 2,600/s | **hybrid** | 685 ms | 0.09 s | **2.1 / 6.3 s** | **61 s** | 23.7 MB | **52** / 152 s | **159 MB** |
| 10,000/s | sliding | 92 ms | 48 s | 181 / 323 s | 360 s | (not comparable\*) | 353 / 698 s | 1.9 GB |
| 10,000/s | none | 126 ms | 55 s | 74 / 135 s | 197 s | 88.0 MB | 186 / 542 s | 0.8 GB |
| 10,000/s | **hybrid** | 1.0 s | 56 s | **78 / 141 s** | **203 s** | 86.7 MB | 190 / 543 s | **0.9 GB** |

\* With a sliding window the 10,000/s run delivered 6.8 M events instead of
12 M (the write policy's per-minute limit lets a different number through when
the writer is slower), so its bytes are not comparable.

In both floods it switched on once, 10–17 s in (backlog 44,000–57,000), and off
once, a few seconds after the last delivery. While on, the bytes are those of
`slidingWindow = false`, as expected.

**Ordinary traffic** (the mix from flood-chunking.md: 200 subscribers, 10
events/s of kinds 1/7/6/0, 120 s): it never switched on, and the bytes equal
`slidingWindow = true`.

| per subscriber | sliding | hybrid | none |
|---|---:|---:|---:|
| initial REQs | 33.1 kB | 33.2 kB | 54.3 kB |
| 120 s of new events | 278.7 kB | 278.1 kB | 540.8 kB |
| RSS per connection | 217 kB | 217 kB | 9 kB |
| CPU websocket thread / all | 22.2 / 31.6 s | 22.0 / 31.7 s | 9.1 / 18.6 s |
| lag p50 / p99 | 110 / 147 ms | 111 / 146 ms | 112 / 136 ms |

## Limits and risks

* Memory per connection stays that of a sliding window (about 217 kB); only
  `slidingWindow = false` saves it.
* The probe (a new REQ) took up to 0.7 s (2,600/s) and 1.0 s (10,000/s) in the
  hybrid runs, against 20–130 ms otherwise, still well below the 3 s stall
  threshold. The likely cause is the seconds before the switch, when the
  backlog builds with per-connection compression; it was not investigated
  further.
* Until it switches on, a flood is delivered as with a sliding window, so lag
  builds up for those first seconds (the backlog of 44,000–57,000 deliveries
  above). A lower `floodEnterLoadPercent` switches earlier at the price of
  switching on for shorter bursts.
* During a flood, clients with a sliding window get one message in a different
  framing than before (a stored block followed by a compressed block). All
  tested implementations accept it, and relays with `slidingWindow = false`
  already send it, but Safari was not tested.
