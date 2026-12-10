#!/usr/bin/env bash
# Run one flood against a strfry image and measure it.
#   bench/flood/run.sh <name> <image> <write-policy plugin dir> [flood.mjs args...]
# Environment:
#   FLOOD_IPS_FILE   file with comma-separated synthetic source IPs for x-real-ip (required; not committed)
#   FLOOD_SLIDING    relay.compression.slidingWindow (default true)
#   FLOOD_HYBRID     relay.compression.floodSharedDeflate (default false)
#   FLOOD_CONF_EXTRA extra config lines appended inside relay { } (e.g. "writer { maxBatchEvents = 0 }")
#   FLOOD_PERF       if set, take FLOOD_PERF gdb stack samples of all strfry threads during the flood
#                    (needs the flood-perf image built from perf.Dockerfile)
#   FLOOD_VERBOSITY  strfry --verbosity (e.g. WARNING)
# Results go to bench/flood/.work/runs/<name>/ (flood.json, timing.jsonl, strfry.log, threads-*.txt, summary.json).
set -euo pipefail

name=$1
image=$2
plugin_dir=$(realpath "$3")
shift 3

here=$(cd "$(dirname "$0")" && pwd)
out="$here/.work/runs/$name"
net=flood-net
redis=flood-redis
relay=flood-strfry
port=${FLOOD_PORT:-17778}
sliding=${FLOOD_SLIDING:-true}

rm -rf "$out"
mkdir -p "$out/db"
: > "$out/timing.jsonl"

docker network inspect "$net" >/dev/null 2>&1 || docker network create "$net" >/dev/null
docker rm -f "$relay" "$redis" >/dev/null 2>&1 || true
docker run -d --name "$redis" --network "$net" redis:alpine >/dev/null

sed -e "s#@PLUGIN@#node --import /harness/timing.mjs /writepolicy/app.mjs#" \
  -e "s#@SLIDING@#$sliding#" -e "s#@FLOODSHARED@#${FLOOD_HYBRID:-false}#" \
  -e "s#@EXTRA@#${FLOOD_CONF_EXTRA:-}#" "$here/strfry.conf.in" > "$out/strfry.conf"

docker run -d --name "$relay" --network "$net" -p "127.0.0.1:$port:7777" \
  --ulimit nofile=524288:524288 \
  -e REDIS_URL="redis://$redis:6379" -e TIMING_OUT=/harness-out/timing.jsonl \
  -v "$plugin_dir:/writepolicy:ro" -v "$here:/harness:ro" -v "$out:/harness-out" \
  -v "$out/db:/app/strfry-db" -v "$out/strfry.conf:/etc/strfry.conf:ro" \
  "$image" ${FLOOD_VERBOSITY:+--verbosity=$FLOOD_VERBOSITY} --config=/etc/strfry.conf relay >/dev/null

for _ in $(seq 50); do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then break; fi
  sleep 0.2
done

# per-thread CPU (tid utime stime, in clock ticks) of the strfry process, and the CPU of the whole container
threads() {
  docker exec "$relay" sh -c 'for t in /proc/1/task/*; do s=$(cat $t/stat); s=${s##*) }; set -- $s; echo "${t##*/} ${12} ${13}"; done; grep usage_usec /sys/fs/cgroup/cpu.stat; grep -E "VmRSS|VmHWM" /proc/1/status' > "$1" || true
}
threads "$out/threads-start.txt"

if [ -n "${FLOOD_PERF:-}" ]; then
  # FLOOD_PERF=<samples>: gdb stack samples of every thread, 1 per second, from 35 s after start
  (
    sleep 35
    docker run --rm --pid="container:$relay" --cap-add SYS_PTRACE --security-opt seccomp=unconfined \
      flood-perf "$FLOOD_PERF" 0.7 "${FLOOD_PERF_DEPTH:-30}" > "$out/stacks.txt" 2>&1 || true
  ) &
  perfpid=$!
fi

node "$here/flood.mjs" --url "ws://127.0.0.1:$port" --out "$out/flood.json" --ips "$(cat "$FLOOD_IPS_FILE")" "$@"

threads "$out/threads-end.txt"
# one stack sample to tell which thread is which (all threads are named "strfry")
docker run --rm --pid="container:$relay" --cap-add SYS_PTRACE --security-opt seccomp=unconfined \
  flood-perf 1 0 400 > "$out/stacks-end.txt" 2>&1 || true
if [ -n "${perfpid:-}" ]; then wait "$perfpid" || true; fi
docker logs "$relay" > "$out/strfry.log" 2>&1
docker rm -f "$relay" "$redis" >/dev/null
node "$here/summarize.mjs" "$out" | tee "$out/summary.json"
