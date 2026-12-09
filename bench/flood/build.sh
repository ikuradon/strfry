#!/usr/bin/env bash
# Build a strfry image for the flood harness from a git revision of this repo.
#   bench/flood/build.sh <rev> <image tag> [checkout with golpe + external/negentropy submodules]
# The submodules are copied from a checkout that has them, so the build needs no network.
set -euo pipefail
rev=$1
tag=$2
here=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$here" rev-parse --show-toplevel)
subs=${3:-$repo}
src=$(mktemp -d "${TMPDIR:-/tmp}/strfry-src.XXXXXX")
git -C "$repo" archive "$rev" | tar -x -C "$src"
rsync -a --exclude .git --exclude '*.o' --exclude '*.a' "$subs/golpe/" "$src/golpe/"
rsync -a --exclude .git --exclude '*.o' "$subs/external/negentropy/" "$src/external/negentropy/"
docker build -q -f "$here/strfry.Dockerfile" -t "$tag" "$src"
rm -rf "$src"
