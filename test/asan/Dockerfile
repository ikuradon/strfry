# Build/test environment for ASan+UBSan builds of strfry. See test/asan/README.md.
#   docker build -t strfry-asan-env test/asan
#   test/asan/build.sh && test/asan/run.sh ./strfry test/asan/stress-slow.conf 120
FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive TZ=UTC
RUN apt-get update && apt-get install -y --no-install-recommends \
    git g++ make pkg-config libtool ca-certificates \
    libssl-dev zlib1g-dev liblmdb-dev libflatbuffers-dev libsecp256k1-dev libzstd-dev \
    libyaml-perl libtemplate-perl libregexp-grammars-perl libjson-xs-perl \
    python3 \
 && rm -rf /var/lib/apt/lists/*
# Node 22 for the existing test suite (test/runTests.sh), as in CI.
COPY --from=node:22-bookworm-slim /usr/local/bin/node /usr/local/bin/node
COPY --from=node:22-bookworm-slim /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm
