#!/usr/bin/env bash
# Idle-loop and zero-connection shutdown check.
#
#   test/asan/idle_check.sh <strfry-binary> [config]   (default test/asan/stress-idle.conf)
#
# 1. Starts the relay with autoPingSeconds = 0 (no other uWS timer), drives a
#    few slow clients into the slow-client cap so the deferred-terminate timer
#    runs, then lets the relay sit idle and measures the CPU time of its
#    process over 5 s. The clients don't reconnect, so the deferred timer is
#    the last uWS timer to run; a leftover loop->delay = 0 then makes the
#    Websocket thread spin in epoll_wait(..., 0) at ~100%.
# 2. Sends SIGUSR1 with no connections open: the relay must exit 0 by itself.
set -uo pipefail
BIN=${1:?binary}; CONF=${2:-test/asan/stress-idle.conf}
if [ -z "${IN_CONTAINER:-}" ]; then
    exec docker run --rm -e IN_CONTAINER=1 -e OUT -v "$PWD:$PWD" -w "$PWD" "${IMG:-strfry-asan-env}" \
        test/asan/idle_check.sh "$BIN" "$CONF"
fi
OUT=${OUT:-test/asan/out}
mkdir -p "$OUT"
TAG=$(basename "$BIN")-idle
LOG=$OUT/$TAG.relay.log
rm -f "$OUT/$TAG".asan.*
export ASAN_OPTIONS="detect_leaks=0:redzone=128:halt_on_error=1:log_path=$OUT/$TAG.asan"
export UBSAN_OPTIONS="print_stacktrace=1:log_path=$OUT/$TAG.asan"
[ -s strfry-db-test-asan/data.mdb ] || { echo "[idle] FAIL: seed the DB first (test/asan/run.sh)"; exit 1; }
FAILS=()

"$BIN" --config "$CONF" relay >"$LOG" 2>&1 &
PID=$!
for i in $(seq 1 300); do (exec 3<>/dev/tcp/127.0.0.1/40560) 2>/dev/null && break; sleep 0.2; done

python3 test/asan/slow_client_stress.py --port 40560 --duration 6 --once --mix slow=4 --deflate 0 --require slow_killed=1 \
    || FAILS+=("no slow-client kill happened")
sleep 3

# loguru names threads only in its own log lines, not in /proc, so measure the
# whole process: every other thread blocks on its queue when there is no load.
ticks() { awk '{print $14 + $15}' /proc/$PID/stat; }
HZ=$(getconf CLK_TCK)
A=$(ticks); sleep 5; B=$(ticks)
PCT=$(( (B - A) * 100 / (5 * HZ) ))
echo "[idle] relay CPU while idle: ${PCT}% (slow-client kills: $(grep -c 'Slow client' "$LOG"))"
[ $PCT -lt 10 ] || FAILS+=("idle relay at ${PCT}% CPU")

echo "[idle] SIGUSR1 with $(( $(grep -c 'Connect from' "$LOG") - $(grep -c 'Disconnect from' "$LOG") )) connections open"
kill -USR1 $PID
for i in $(seq 1 15); do kill -0 $PID 2>/dev/null || break; sleep 1; done
if kill -0 $PID 2>/dev/null; then FAILS+=("relay did not exit within 15s of SIGUSR1 with no connections"); kill -9 $PID; fi
wait $PID; RC=$?
[ $RC = 0 ] || FAILS+=("relay exit code $RC")

R=$(cat "$OUT/$TAG".asan.* 2>/dev/null | grep -E 'ERROR: AddressSanitizer|runtime error:' | sort | uniq -c)
[ -z "$R" ] || FAILS+=("sanitizer: $R")
if [ ${#FAILS[@]} != 0 ]; then echo "[idle] FAIL ($TAG): ${FAILS[*]}"; exit 1; fi
echo "[idle] PASS ($TAG)"
