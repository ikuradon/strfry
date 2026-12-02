# ASan/UBSan stress test for slow-client and disconnect paths

Reproduces two websocket-thread memory errors that crashed a production relay,
and checks they stay fixed:

1. **Double teardown after a slow-client terminate.** `terminate()` was called
   from inside the `uS::Async` callback. If the terminated socket still had an
   event later in the same `epoll_wait()` batch, uWS dispatched it to the
   closed socket and ran `onEnd` a second time: `onDisconnection` on a deleted
   `Connection` (`renderIP()` on freed memory, double `delete`), a second
   `removeWebSocket()`, and the WebSocket queued for deletion twice.
   ASan: `heap-use-after-free` in the `onDisconnection` lambda.
2. **Send-completion callback after a close handshake.** When the client sends
   CLOSE, `WebSocket::close()` calls `onDisconnection` (the `Connection` is
   deleted) and then keeps draining the queued sends. The completion
   callback got a live `ws` and did
   `((Connection*)ws->getUserData())->stats.pendingOutbound -= size`, but
   `close()` had already replaced the user data with a 16-byte `uS::Timer*`
   (`startTimeout()`), so it wrote 72 bytes past that allocation into
   whatever came next. ASan: `heap-buffer-overflow` in the send callback.
   This happens with `maxPendingOutboundBytes = 0` too.

## Requirements

Docker (the scripts assume rootless docker, where container root is your
user). Everything else is in the image:

    docker build -t strfry-asan-env test/asan

## Build

    test/asan/build.sh                 # ASan + UBSan, -O1, in-tree (./strfry)
    cp strfry test/asan/out/strfry.asan

Use `make clean` before and after if you mix this with normal builds:
the object files are shared.

## Run

    test/asan/run.sh test/asan/out/strfry.asan test/asan/stress-slow.conf  120
    test/asan/run.sh test/asan/out/strfry.asan test/asan/stress-close.conf 120

The first run seeds `./strfry-db-test-asan/` with ~110k events.
`run.sh` starts the relay, runs `slow_client_stress.py` and exits non-zero
if ASan or UBSan reported anything or the relay died. Logs and reports are in
`test/asan/out/`.

* `stress-slow.conf`: `maxPendingOutboundBytes = 256KiB`, so the slow-client
  cap fires all the time (bug 1).
* `stress-close.conf`: `maxPendingOutboundBytes = 0`, so only the close
  handshake, ping timeout and abrupt-RST paths run (bug 2).

Both use `autoPingSeconds = 3`. Client kinds and their counts are chosen with
`--mix`, for example `--mix slow=30,reader=2` to run bug 1 alone. Run
`slow_client_stress.py --help` for the kinds.

`ASAN_OPTIONS` sets `redzone=128` so that bug 2's write, 72 bytes past a
16-byte allocation, always lands in a redzone instead of a neighbouring live
object.
