#!/usr/bin/env bash
# Full check of one binary: both stress configs (REPS times each, with the
# minimum per-path counts below) and the idle-CPU / zero-connection check.
#
#   test/asan/matrix.sh <strfry-binary> [duration-seconds=120] [reps=1]
#
# Exits 1 if any run failed.
set -uo pipefail
BIN=${1:?binary}; DUR=${2:-120}; REPS=${3:-1}
MIX="slow=20,closer=20,pingto=4,reader=4,abrupt=4,idle=200"
COMMON="reader_ok=10,pingto_ok=5,idle_ok=100,deflate_negotiated=100,abrupt_done=20,closer_ok=50"
RC=0
FILTER='^\[(run|stress|idle)\] (final|log|config|disc|PASS|FAIL|check|REQ|relay|SIGUSR1)'
step() { local out rc; out=$("$@" 2>&1); rc=$?; grep -E "$FILTER" <<<"$out"; [ $rc = 0 ] || RC=1; }
for i in $(seq 1 "$REPS"); do
    export REQUIRE_LOG="Slow client=20,(1000/bye)=50,compression=Y=100"
    step test/asan/run.sh "$BIN" test/asan/stress-slow.conf "$DUR" --mix "$MIX" --limit 20000 --require "$COMMON,slow_killed=5"
    export REQUIRE_LOG="auto ping timeout=10,(1000/bye)=50,compression=Y=100"
    step test/asan/run.sh "$BIN" test/asan/stress-close.conf "$DUR" --mix "$MIX" --limit 20000 --require "$COMMON"
done
step test/asan/idle_check.sh "$BIN"
echo "[matrix] $(basename "$BIN"): $([ $RC = 0 ] && echo PASS || echo FAIL)"
exit $RC
