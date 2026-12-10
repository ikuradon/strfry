# Deploying the flood-chunking change

What it changes and why: [flood-chunking.md](flood-chunking.md).

## Build

The production image is the standard build (the repository's `Dockerfile`)
with node added for the write policy, running as root. Build the standard image
from the deploy commit, then build the production layer on top of it as before,
changing only the base tag.

1. Standard image, from a normal clone (not a `git worktree`: the
   `Dockerfile` copies the checkout and runs `git submodule update --init`, which
   needs a real `.git` directory):

       git clone <strfry fork> strfry && cd strfry
       git checkout <deploy commit>
       docker build -t strfry:<deploy commit> .

2. Production layer: the existing production Dockerfile, with its `FROM`
   pointing at the new tag. In outline:

       FROM strfry:<deploy commit>
       USER root
       RUN apk add --no-cache nodejs npm
       # ... copy the write policy and its dependencies, as today ...

Nothing else in the image changes: same base (alpine), same runtime
libraries, same entrypoint (`/app/strfry relay`).

## Configuration

No config change is required. The new options have defaults that apply when
they are absent from the config file:

| option | default | meaning |
|---|---|---|
| `relay.writer.maxBatchEvents` | `1000` | accepted events per writer commit when the writer has a backlog (0 = unlimited, the old behaviour) |
| `relay.writer.maxBatchMilliseconds` | `100` | commit after this long since the first accepted event of a piece (0 = no time limit) |
| `relay.fanoutTimesliceMicroseconds` | `5000` | longest uninterrupted stretch the websocket thread spends delivering new events before serving other work (0 = unlimited, the old behaviour) |

All three are read at use time, so they can be changed in the config file
without a restart.

`relay.compression.slidingWindow` keeps its current value. Setting it to
`false` makes delivery to many subscribers much cheaper (one compression per
event instead of one per subscriber, about 9 kB instead of 217 kB of memory per
connection) at the cost of bandwidth: about 2 times the bytes per subscriber
for ordinary traffic and 1.5 times during a flood. See "Bandwidth" in
[flood-chunking.md](flood-chunking.md). It needs a restart.

`relay.compression.floodSharedDeflate` (default `false`, no restart needed)
keeps the sliding window for ordinary traffic and switches to shared
compression only during a flood; see
[flood-hybrid-compression.md](flood-hybrid-compression.md). Turning it on is a
config change and is not needed for this deploy.

## After deploying

* `GET /metrics` has a new gauge, `strfry_fanout_backlog`: deliveries to
  subscribers waiting on the websocket thread. It should be 0 nearly all the
  time; it rises during a flood and falls back afterwards.
* `strfry_write_batch_size` (size of the last commit) should stay at or below
  `maxBatchEvents`.
* The write policy plugin receives the same request lines as before.

## Rollback

Deploy the previous image. The database format is unchanged. Older builds
ignore the new config options (checked: an older build loads a config file that
contains them and starts normally), so the config file can stay as it is.
