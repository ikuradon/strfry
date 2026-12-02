#!/usr/bin/env bash
# Run the slow-client stress test against an ASan/UBSan build of strfry.
#
#   test/asan/run.sh <strfry-binary> <config> [duration-seconds] [--mix ...]
#
# Runs inside the strfry-asan-env container (see test/asan/Dockerfile) when
# invoked on the host; set IN_CONTAINER=1 to run directly. Exits 1 if the
# sanitizer reported anything or the relay died.
set -uo pipefail
BIN=${1:?binary}; CONF=${2:?config}; DUR=${3:-60}; shift 3 2>/dev/null || shift $#
if [ -z "${IN_CONTAINER:-}" ]; then
    exec docker run --rm -e IN_CONTAINER=1 -v "$PWD:$PWD" -w "$PWD" "${IMG:-strfry-asan-env}" \
        test/asan/run.sh "$BIN" "$CONF" "$DUR" "$@"
fi

OUT=${OUT:-test/asan/out}
mkdir -p "$OUT" strfry-db-test-asan
TAG=$(basename "$BIN")-$(basename "$CONF" .conf)
LOG=$OUT/$TAG.relay.log
rm -f "$OUT/$TAG".asan.*

# redzone=128: the close-handshake bug writes 72 bytes past a 16-byte uS::Timer;
# a bigger redzone makes ASan catch that deterministically.
export ASAN_OPTIONS="detect_leaks=0:redzone=128:abort_on_error=0:halt_on_error=1:log_path=$OUT/$TAG.asan"
export UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=0:log_path=$OUT/$TAG.asan"

if [ ! -s strfry-db-test-asan/data.mdb ]; then
    echo "[run] seeding DB"
    perl test/utils/generate-seed-data.pl -o - 2>/dev/null \
      | ASAN_OPTIONS=detect_leaks=0 "$BIN" --config "$CONF" import --no-verify >/dev/null 2>&1
fi

"$BIN" --config "$CONF" relay >"$LOG" 2>&1 &
PID=$!
for i in $(seq 1 100); do
    (exec 3<>/dev/tcp/127.0.0.1/40560) 2>/dev/null && break
    sleep 0.2
done

python3 test/asan/slow_client_stress.py --port 40560 --duration "$DUR" "$@" &
SPID=$!
while kill -0 $SPID 2>/dev/null; do
    if ! kill -0 $PID 2>/dev/null; then echo "[run] relay exited early"; kill $SPID 2>/dev/null; break; fi
    sleep 1
done
wait $SPID 2>/dev/null

ALIVE=1
if kill -0 $PID 2>/dev/null; then kill -INT $PID; sleep 2; kill -9 $PID 2>/dev/null; else ALIVE=0; fi
wait $PID 2>/dev/null

echo "[run] slow-client terminations: $(grep -c 'Slow client' "$LOG")"
echo "[run] disconnects: $(grep -c 'Disconnect from' "$LOG")"
REPORTS=$(cat "$OUT/$TAG".asan.* 2>/dev/null | grep -E 'ERROR: AddressSanitizer|runtime error:' | sort | uniq -c)
if [ -n "$REPORTS" ] || [ $ALIVE = 0 ]; then
    echo "[run] FAIL ($TAG): relay alive=$ALIVE"
    echo "$REPORTS"
    tail -5 "$LOG"
    exit 1
fi
echo "[run] PASS ($TAG): no sanitizer reports"
