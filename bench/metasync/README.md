# LMDB meta page sync: write cost

strfry opened LMDB with `MDB_CREATE`, which as an environment flag means
`MDB_NOMETASYNC`: at commit the data pages were synced but the meta page
was not, so the last commits before a power loss or kernel crash could be
lost (hoytech/strfry#282; the database stays consistent). With the fix,
each commit also writes its meta page through LMDB's synchronous file
descriptor, one more synced write per commit.

`measure.sh` measures what that costs on a given disk. It imports the same
events with two strfry images, one without the fix and one with it, into
fresh databases, and compares the time per commit and the events per second.
Each image runs in turn, the order alternating between rounds.

    bench/metasync/measure.sh --old-image <image without the fix> \
        --new-image <image with the fix> --scratch <directory on the disk to measure>

* `--scratch` must be an existing directory on the same filesystem (and
  device) as the database whose disk is in question, and must not be a
  database directory. The script creates `metasync-<time>/` inside it,
  writes only there, and removes it at the end (`--keep` keeps it). Space
  needed: about 500 MB with the defaults.
* Nothing touches an existing database: every run imports into a new empty
  one. A busy disk adds noise, so compare the rounds; the script prints the
  median.
* `strfry import --write-batch=B --debounce-millis=0` commits whatever is
  queued, at most B events, like the relay's writer. `B = 1` is the worst
  case, close to a relay writing one event per commit under light load;
  larger batches are what a relay does under load. The times are taken from
  strfry's own log (from its first line about the import to the last
  commit), so container start-up is not counted, and the commits are
  counted from the log.
* The images need `sh`. The strfry binary is found with `command -v strfry`
  or at `/app/strfry`; otherwise pass `--strfry <path>`. Containers run with
  `--network none`, and with the caller's uid under rootful Docker (under
  rootless Docker, container root already is the caller). Podman is not
  supported. Needs bash 4 or later.
* `strfry info` of an image with the fix prints `LMDB meta page sync: yes`;
  the script checks this before measuring.

Options: `--commits N` (a run imports N x B events; default 2000), `--batches "1 10 100"`,
`--rounds 3`, `--events <file.jsonl>` to import real events instead of
generated ones (enough lines, ids not already in a database).

Run time with the defaults: 18 imports (2 images x 3 batch sizes x 3 rounds,
222,000 events per image and round). About 3 to 5 minutes on SSDs; on
spinning disks, where a synced write takes several milliseconds, up to about
20 minutes. A shorter first look: `--commits 500 --rounds 1`.

Output: one line per run, then a table (the numbers here are only an illustration):

    batch     events   old cmts   new cmts  old ms/commit  new ms/commit   old ev/s   new ev/s  new/old
    1           2000       2000       2000          0.400          0.700       2500       1428     1.75
    ...

`new/old` is the ratio of the import times: 1.75 means writing takes 75 %
longer with the fix. With batch 1, `ms/commit` is the time of one commit
with its event, about the delay a client sees before its OK when the relay
is not busy. With larger batches a commit takes whatever is queued, so a
build with slower commits makes fewer, larger ones: compare `ev/s` and
`new/old` there, not `ms/commit`. Raw numbers are in `results.csv` in the work directory (kept
with `--keep`).
