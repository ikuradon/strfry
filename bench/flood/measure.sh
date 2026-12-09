#!/usr/bin/env bash
# Run the before/after matrix of docs/flood-chunking.md for one image.
#   bench/flood/measure.sh <label> <image> <write-policy plugin dir> [repeats (default 2)]
# Results: bench/flood/.work/runs/<label>-<condition>-<k>/summary.json
set -uo pipefail
label=$1; image=$2; plugin=$3; reps=${4:-2}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$here/.work"
run() { # name [env...] -- flood args
  local name=$1; shift
  echo "$(date -u +%T) $name" >> "$here/.work/measure.log"
  "$here/run.sh" "$name" "$image" "$plugin" "$@" > "$here/.work/$name.out" 2>&1 || echo "$name failed" >> "$here/.work/measure.log"
}
mid=(--normalRate 1200 --hotRate 1400 --drainSeconds 120)
f10=(--normalRate 4500 --hotRate 5500 --drainSeconds 120)
s0=(--subscribers 0 --subscriberWorkers 1)
s40=(--subscribers 40 --subscriberWorkers 8)
for k in $(seq "$reps"); do
  run "$label-mid-s0-$k" "${mid[@]}" "${s0[@]}"
  run "$label-mid-s40-$k" "${mid[@]}" "${s40[@]}"
  run "$label-f10-s0-$k" "${f10[@]}" "${s0[@]}"
  run "$label-f10-s40-$k" "${f10[@]}" "${s40[@]}"
done
FLOOD_SLIDING=false run "$label-f10-s40-nosliding-1" "${f10[@]}" "${s40[@]}"
