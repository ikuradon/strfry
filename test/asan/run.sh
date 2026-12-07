#!/usr/bin/env bash
# Run the slow-client stress test against a (preferably ASan/UBSan) build of strfry.
#
#   test/asan/run.sh <strfry-binary> <config> [duration-seconds] [stress args ...]
#
# Environment:
#   REQUIRE_LOG  comma separated "pattern=min" counts the relay log must reach
#                (fixed-string grep -c), e.g. "Slow client=1,auto ping timeout=1"
#   SIGUSR1=0    don't send SIGUSR1 (graceful shutdown) near the end of the load
#   RELOAD=0     don't rewrite the config file (config reload) during the load
#   IMG          docker image (default strfry-asan-env); IN_CONTAINER=1 runs directly
#
# PASS needs all of: DB seeded, relay listening, stress client exit 0 (its
# --require counters met), every REQUIRE_LOG count met, at least two config
# reloads applied, the relay exiting 0 by itself after SIGUSR1 once the load
# stops, and no ASan/UBSan report.
set -uo pipefail
BIN=${1:?binary}; CONF=${2:?config}; DUR=${3:-60}; shift 3 2>/dev/null || shift $#
if [ -z "${IN_CONTAINER:-}" ]; then
    exec docker run --rm -e IN_CONTAINER=1 -e REQUIRE_LOG -e SIGUSR1 -e RELOAD -e OUT \
        -v "$PWD:$PWD" -w "$PWD" "${IMG:-strfry-asan-env}" \
        test/asan/run.sh "$BIN" "$CONF" "$DUR" "$@"
fi

OUT=${OUT:-test/asan/out}
mkdir -p "$OUT" strfry-db-test-asan
TAG=$(basename "$BIN")-$(basename "$CONF" .conf)
LOG=$OUT/$TAG.relay.log
RCONF=$OUT/$TAG.conf
cp "$CONF" "$RCONF"
rm -f "$OUT/$TAG".asan.*
FAILS=()
fail() { FAILS+=("$*"); echo "[run] check failed: $*"; }

# redzone=128: the close-handshake bug writes 72 bytes past a 16-byte uS::Timer;
# a bigger redzone makes ASan catch that deterministically.
export ASAN_OPTIONS="detect_leaks=0:redzone=128:abort_on_error=0:halt_on_error=1:log_path=$OUT/$TAG.asan"
export UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=0:log_path=$OUT/$TAG.asan"

if [ ! -s strfry-db-test-asan/data.mdb ]; then
    echo "[run] seeding DB"
    if ! perl test/utils/generate-seed-data.pl -o - \
        | ASAN_OPTIONS=detect_leaks=0 "$BIN" --config "$RCONF" import --no-verify >"$OUT/seed.log" 2>&1; then
        echo "[run] FAIL: seeding failed"; tail -5 "$OUT/seed.log"; rm -f strfry-db-test-asan/data.mdb; exit 1
    fi
fi
NEV=$(ASAN_OPTIONS=detect_leaks=0 "$BIN" --config "$RCONF" scan --count '{"kinds":[1]}' 2>/dev/null | tail -1)
if ! [ "${NEV:-0}" -ge 10000 ] 2>/dev/null; then echo "[run] FAIL: DB has only '${NEV}' kind-1 events"; exit 1; fi

"$BIN" --config "$RCONF" relay >"$LOG" 2>&1 &
PID=$!
UP=0
for i in $(seq 1 300); do
    if (exec 3<>/dev/tcp/127.0.0.1/40560) 2>/dev/null; then UP=1; break; fi
    kill -0 $PID 2>/dev/null || break
    sleep 0.2
done
if [ $UP = 0 ]; then echo "[run] FAIL: relay did not start listening"; tail -5 "$LOG"; kill -9 $PID 2>/dev/null; exit 1; fi

python3 test/asan/slow_client_stress.py --port 40560 --duration "$DUR" "$@" &
SPID=$!

RELOADS_SENT=0
SIGNALLED=0
T0=$(date +%s)
while kill -0 $SPID 2>/dev/null; do
    if ! kill -0 $PID 2>/dev/null; then
        # after SIGUSR1 the relay legitimately exits once the last client leaves
        [ $SIGNALLED = 1 ] && break
        echo "[run] relay exited early"; kill $SPID 2>/dev/null; break
    fi
    NOW=$(( $(date +%s) - T0 ))
    if [ "${RELOAD:-1}" != 0 ] && [ $NOW -lt $((DUR - 10)) ] && [ $((NOW % 5)) = 2 ] && [ $RELOADS_SENT -lt $((NOW / 5 + 1)) ]; then
        # alternate a reloadable key so every rewrite is a real change
        # (the read policy keys, eg restrictedReadKinds, are startup-only)
        if grep -q 'maxFilterLimit = 100000$' "$RCONF"; then sed -i 's/maxFilterLimit = 100000$/maxFilterLimit = 100001/' "$RCONF"; else sed -i 's/maxFilterLimit = 100001$/maxFilterLimit = 100000/' "$RCONF"; fi
        RELOADS_SENT=$((RELOADS_SENT + 1))
    fi
    if [ "${SIGUSR1:-1}" != 0 ] && [ $SIGNALLED = 0 ] && [ $NOW -ge $((DUR - 8)) ]; then
        echo "[run] sending SIGUSR1 (graceful shutdown) with load still running"
        kill -USR1 $PID; SIGNALLED=1
    fi
    sleep 1
done
wait $SPID; SRC=$?
[ $SRC = 0 ] || fail "stress client exit $SRC"

RRC=
if [ "${SIGUSR1:-1}" != 0 ] && [ $SIGNALLED = 1 ]; then
    # all clients are gone now: the relay must finish its graceful shutdown by itself
    for i in $(seq 1 60); do kill -0 $PID 2>/dev/null || break; sleep 1; done
    if kill -0 $PID 2>/dev/null; then
        fail "relay still running 60s after SIGUSR1 and the end of the load"
        kill -9 $PID 2>/dev/null
    fi
    wait $PID; RRC=$?
    [ "$RRC" = 0 ] || fail "relay exit code $RRC after graceful shutdown"
    grep -q "All connections closed, shutting down" "$LOG" || fail "no 'All connections closed' in relay log"
else
    if kill -0 $PID 2>/dev/null; then kill -INT $PID; sleep 2; kill -9 $PID 2>/dev/null; else fail "relay died"; fi
    wait $PID 2>/dev/null
fi

if [ "${RELOAD:-1}" != 0 ]; then
    NREL=$(grep -c "CONFIG: successfully installed" "$LOG")
    echo "[run] config reloads applied: $((NREL - 1)) (rewrites: $RELOADS_SENT)"
    [ $((NREL - 1)) -ge 2 ] || fail "only $((NREL - 1)) config reloads applied"
fi

IFS=',' read -ra REQS <<< "${REQUIRE_LOG:-}"
for r in "${REQS[@]}"; do
    [ -n "$r" ] || continue
    pat=${r%=*}; min=${r##*=}
    n=$(grep -cF -- "$pat" "$LOG")
    echo "[run] log '$pat': $n (need >= $min)"
    [ "$n" -ge "$min" ] || fail "log '$pat' $n < $min"
done
echo "[run] disconnects: $(grep -c 'Disconnect from' "$LOG"), compression=Y connects: $(grep -c 'compression=Y' "$LOG")"

REPORTS=$(cat "$OUT/$TAG".asan.* 2>/dev/null | grep -E 'ERROR: AddressSanitizer|runtime error:|ERROR: LeakSanitizer' | sort | uniq -c)
[ -z "$REPORTS" ] || fail "sanitizer reports: $REPORTS"

if [ ${#FAILS[@]} != 0 ]; then
    echo "[run] FAIL ($TAG): ${FAILS[*]}"
    tail -3 "$LOG"
    exit 1
fi
echo "[run] PASS ($TAG)"
