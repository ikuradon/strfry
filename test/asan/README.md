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

It also covers the follow-up fixes:

3. **SIGUSR1 `stopListening()` from the Async callback.** A listen-socket
   event left in the same batch hits the closed socket (accept EBADF), and
   uWS's accept-retry timer then uses the deleted `ListenSocket` one second
   later. ASan: `heap-use-after-free` in `accept_cb<..., true>`. Graceful
   shutdown with no connections open also never exited.
4. **Idle spin.** The deferred zero-delay timer left `loop->delay = 0`, so
   with `autoPingSeconds = 0` the idle websocket thread ran at 100% CPU.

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

    test/asan/matrix.sh test/asan/out/strfry.asan 120 2   # everything below, 2 reps

or the pieces:

    test/asan/run.sh <bin> test/asan/stress-slow.conf  120 [stress args]
    test/asan/run.sh <bin> test/asan/stress-close.conf 120 [stress args]
    test/asan/idle_check.sh <bin>

The first run seeds `./strfry-db-test-asan/` with ~110k events. `run.sh`:

* starts the relay and runs `slow_client_stress.py` against it;
* rewrites the config every 5 s (toggling `restrictedReadKinds`), so the
  relay reloads it under load;
* sends SIGUSR1 (graceful shutdown) 8 s before the end, with load and
  long-lived connections still open; the relay must then exit 0 by itself
  once the clients are gone.

It FAILs unless the DB was seeded, the relay came up, the stress client
exited 0, the stress client's `--require` per-path counters were met, the
`REQUIRE_LOG` relay-log counts were met, at least two reloads were applied,
the graceful shutdown completed with exit 0, and there were no ASan/UBSan
reports. `matrix.sh` holds the minimum counts used for each config.

Configs (both have permessage-deflate on, `autoPingSeconds = 5`):

* `stress-slow.conf`: `maxPendingOutboundBytes = 256KiB`, so the slow-client
  cap fires all the time (bug 1).
* `stress-close.conf`: `maxPendingOutboundBytes = 0`, so only the close
  handshake, ping timeout and abrupt-RST paths run (bug 2).
* `stress-idle.conf`: cap on and `autoPingSeconds = 0`, for `idle_check.sh`.

Client kinds (`--mix kind=threads`, see `slow_client_stress.py --help`):
slow, closer (verifies the relay's CLOSE reply), pingto, reader, abrupt, and
idle (long-lived connections that answer pings; `matrix.sh` runs 200).
Half the clients offer permessage-deflate.

`idle_check.sh` drives a few clients into the slow-client cap without
reconnecting, so that the deferred timer is the last uWS timer to run. It
then checks that the idle relay uses under 10% CPU (it used to spin in
`epoll_wait(..., 0)` with `autoPingSeconds = 0`), and that SIGUSR1 with no
connections makes it exit 0.

`ASAN_OPTIONS` sets `redzone=128` so that bug 2's write, 72 bytes past a
16-byte allocation, always lands in a redzone instead of a neighbouring live
object.

The same scripts run a non-sanitized build (for example an `-O3` release
binary). Only crashes, exit codes and the per-path counts are checked then.
