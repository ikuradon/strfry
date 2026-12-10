#!/usr/bin/env bash
# Ordinary traffic against a strfry image (no write policy plugin): see mix.mjs.
#   bench/flood/mix.sh <name> <image> [mix.mjs args...]
# FLOOD_SLIDING sets relay.compression.slidingWindow (default true), FLOOD_HYBRID
# relay.compression.floodSharedDeflate (default false).
# Results: bench/flood/.work/runs/<name>/ (mix.json, threads-*.txt, strfry.log).
set -euo pipefail
name=$1; image=$2; shift 2
here=$(cd "$(dirname "$0")" && pwd)
out="$here/.work/runs/$name"
relay=flood-strfry
port=${FLOOD_PORT:-17778}
rm -rf "$out"; mkdir -p "$out/db"
docker rm -f "$relay" >/dev/null 2>&1 || true
sed -e "s#@PLUGIN@##" -e "s#@SLIDING@#${FLOOD_SLIDING:-true}#" -e "s#@FLOODSHARED@#${FLOOD_HYBRID:-false}#" -e "s#@EXTRA@##" "$here/strfry.conf.in" > "$out/strfry.conf"
docker run -d --name "$relay" -p "127.0.0.1:$port:7777" --ulimit nofile=524288:524288 \
  -v "$out/db:/app/strfry-db" -v "$out/strfry.conf:/etc/strfry.conf:ro" "$image" --config=/etc/strfry.conf relay >/dev/null
for _ in $(seq 50); do (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break; sleep 0.2; done
threads() {
  docker exec "$relay" sh -c 'for t in /proc/1/task/*; do s=$(cat $t/stat); s=${s##*) }; set -- $s; echo "${t##*/} ${12} ${13}"; done; grep usage_usec /sys/fs/cgroup/cpu.stat; grep -E "VmRSS|VmHWM" /proc/1/status' > "$1" || true
}
threads "$out/threads-start.txt"
(cd "$here" && node mix.mjs --url "ws://127.0.0.1:$port" --out "$out/mix.json" --relay "$relay" "$@")
threads "$out/threads-end.txt"
docker run --rm --pid="container:$relay" --cap-add SYS_PTRACE --security-opt seccomp=unconfined flood-perf 1 0 400 > "$out/stacks-end.txt" 2>&1 || true
docker logs "$relay" > "$out/strfry.log" 2>&1
docker rm -f "$relay" >/dev/null
