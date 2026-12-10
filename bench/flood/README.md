# Flood harness

Floods a local strfry (in docker, with a writePolicy plugin and Redis next to
it) with synthetic ephemeral events and measures what clients see. Used for
[docs/flood-chunking.md](../../docs/flood-chunking.md). Nothing here talks to a
real relay.

    bench/flood/build.sh <git rev> <image tag> [checkout that has the golpe and negentropy submodules]
    docker build -f bench/flood/signer.Dockerfile -t wp-harness-signer bench/flood
    docker build -f bench/flood/perf.Dockerfile -t flood-perf bench/flood
    (cd bench/flood && npm ci)
    FLOOD_IPS_FILE=<file> bench/flood/measure.sh <label> <image tag> <plugin dir> [repeats]
    python3 bench/flood/table.py bench/flood/.work/runs/<label>-*

* `<plugin dir>` holds the write policy (`app.mjs` with its `lib`,
  `node_modules` and data files); it runs as
  `node --import /harness/timing.mjs /writepolicy/app.mjs`.
* `FLOOD_IPS_FILE` is a comma-separated list of source addresses sent in
  `x-real-ip`, chosen so that the policy treats them as ordinary foreign
  clients. It is not committed.
* `flood.mjs`: publishers send `--normalRate` events/s from 10,000 keys that
  stay under the policy's rate limit and `--hotRate` from 100 keys that hit it;
  subscribers (permessage-deflate) REQ the event kind; a probe sends a REQ that
  matches nothing every 200 ms and times its EOSE. A probe that takes 3 s or
  more is a stall; consecutive ones count as one episode.
* `run.sh` also records per-thread CPU of strfry and the CPU of the whole
  container (strfry and the plugin) and, with `FLOOD_PERF=<n>`, takes `n` gdb
  stack samples of all threads (`pmp-summary.py` summarises them). gdb stops
  the process while it samples, so do not use those runs for timing.
* Signing and the subscribers run on the same machine as strfry, so absolute
  numbers are for that machine only.
* `mix.sh <label> <image tag> [mix.mjs options]` runs ordinary traffic
  instead of a flood (no plugin): stored history, 200 subscribers with three
  typical REQs each, then 10 events/s of kinds 1, 7, 6 and 0 for 120 s. It
  reports the bytes each subscriber received on the wire and as text, the
  delivery lag and strfry's RSS (`mix.json`). `FLOOD_SLIDING=false` (also for
  `run.sh`) turns off `relay.compression.slidingWindow`; `flood.mjs` reports
  subscriber wire bytes too.
