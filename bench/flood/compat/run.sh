#!/usr/bin/env bash
# Compression compatibility test: one strfry with relay.compression.floodSharedDeflate
# switching on and off every few hundred milliseconds, and subscribers in several
# WebSocket implementations that keep a sliding window. See README.md.
#   bench/flood/compat/run.sh <strfry source dir with a built ./strfry> <build image> <out dir> [clients...]
# clients: ws native chromium firefox go-coder go-gorilla rust-yawc python (default: all)
set -euo pipefail
src=$(cd "$1" && pwd); image=$2; out=$3; shift 3
clients=("${@:-ws native chromium firefox go-coder go-gorilla rust-yawc python}")
read -r -a clients <<< "${clients[*]}"
here=$(cd "$(dirname "$0")" && pwd)
port=${COMPAT_PORT:-17790}
url="ws://127.0.0.1:$port"
relay=compat-strfry
mkdir -p "$out"; out=$(cd "$out" && pwd)
rm -rf "$out/db" "$out"/*.jsonl; mkdir -p "$out/db"

sed -e 's#^db = .*#db = "/out/db/"#' -e 's#bind = .*#bind = "0.0.0.0"#' \
    -e "s#floodSharedDeflate = .*#floodSharedDeflate = ${COMPAT_FLOOD:-true}#" -e "s#slidingWindow = .*#slidingWindow = ${COMPAT_SLIDING:-true}#" \
    -e 's#floodEnterBacklog = .*#floodEnterBacklog = 200#' -e 's#floodEnterLoadPercent = .*#floodEnterLoadPercent = 0#' \
    -e 's#floodHoldMilliseconds = .*#floodHoldMilliseconds = 100#' \
    "$src/strfry.conf" > "$out/strfry.conf"
docker rm -f "$relay" >/dev/null 2>&1 || true
docker run -d --name "$relay" -p "127.0.0.1:$port:7777" -v "$src:/src:ro" -v "$out:/out" "$image" \
  /src/strfry --config=/out/strfry.conf relay >/dev/null
for _ in $(seq 50); do (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break; sleep 0.2; done

node "$here/publish.mjs" seed "$url" "$out/state.json"
since=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$out/state.json')).since)")
until=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$out/state.json')).seedUntil)")
args=("$url" "$since" "$until")

pids=(); browsers=()
hport=17791
for c in "${clients[@]}"; do
  o="$out/$c.jsonl"
  case $c in
    ws|native) node "$here/client-node.mjs" "$c" "$url" "$o" "$since" "$until" & pids+=($!) ;;
    chromium|firefox)
      node "$here/browser.mjs" $hport "$url" "$o" "$since" "$until" & pids+=($!)
      sleep 0.3
      prof=$(mktemp -d "$out/profile-$c.XXXX")
      if [ $c = chromium ]; then
        chromium --headless=new --no-first-run --user-data-dir="$prof" "http://127.0.0.1:$hport/" >/dev/null 2>&1 & browsers+=($!)
      else
        firefox --headless --no-remote --profile "$prof" "http://127.0.0.1:$hport/" >/dev/null 2>&1 & browsers+=($!)
      fi
      hport=$((hport + 1)) ;;
    go-coder|go-gorilla) "$here/$c/client" "$url" "$o" "$since" "$until" & pids+=($!) ;;
    rust-yawc) "$here/rust-yawc/target/release/compat-yawc" "$url" "$o" "$since" "$until" & pids+=($!) ;;
    python) "${COMPAT_PYTHON:-python3}" "$here/client.py" "$url" "$o" "$since" "$until" & pids+=($!) ;;
  esac
done
sleep "${COMPAT_WARMUP:-8}" # browsers take a while to start

node "$here/publish.mjs" run "$url" "$out/state.json"
for p in "${pids[@]}"; do timeout 60 tail --pid="$p" -f /dev/null || kill "$p" 2>/dev/null || true; done
for b in "${browsers[@]}"; do kill "$b" 2>/dev/null || true; done
docker logs "$relay" > "$out/strfry.log" 2>&1
docker rm -f "$relay" >/dev/null

echo "relay: $(grep -c 'sharing compressed' "$out/strfry.log") switches to shared compression, $(grep -c 'back to per-connection' "$out/strfry.log") back; connections: $(grep -o 'compression=. sliding=.' "$out/strfry.log" | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
node "$here/check.mjs" "$out/state.json" $(for c in "${clients[@]}"; do echo "$out/$c.jsonl"; done)
