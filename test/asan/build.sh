#!/usr/bin/env bash
# Build strfry with AddressSanitizer + UndefinedBehaviorSanitizer inside the
# strfry-asan-env container (see test/asan/Dockerfile). Run from the repo root.
set -euo pipefail
IMG=${IMG:-strfry-asan-env}
SAN=${SAN:-address,undefined}
GITDIR=$(git rev-parse --git-common-dir | xargs realpath)
# Rootless docker assumed (container root == host user); add -u for rootful.
docker run --rm -e HOME=/tmp -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0="*" \
    -e XCXXFLAGS="-fsanitize=$SAN -fno-omit-frame-pointer" \
    -v "$PWD:$PWD" -v "$GITDIR:$GITDIR:ro" -w "$PWD" "$IMG" \
    make -j"$(nproc)" \
        OPT="-O1 -g -fno-omit-frame-pointer -fsanitize=$SAN" \
        XLDFLAGS="-fsanitize=$SAN" "$@"
