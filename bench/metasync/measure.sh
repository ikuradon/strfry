#!/usr/bin/env bash
# Compare LMDB write latency and throughput of two strfry images: one that
# leaves meta pages unsynced at commit (before hoytech/strfry#282 was fixed)
# and one that syncs them. See README.md.
#
#   measure.sh --old-image IMG --new-image IMG --scratch DIR [options]
#
# Writes only below DIR/metasync-<time>/ (fresh databases), never to an
# existing strfry database.
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: measure.sh --old-image IMG --new-image IMG --scratch DIR [options]

  --old-image IMG     strfry image without the fix (e.g. the one in use now)
  --new-image IMG     strfry image with the fix
  --scratch DIR       existing directory on the disk to measure; a new
                      subdirectory metasync-<time>/ is created in it
  --strfry PATH       path of the strfry binary inside the images
                      (default: found with `command -v strfry`, then /app/strfry)
  --commits N         a run imports N x B events (default 2000)
  --batches "B ..."   at most B events per commit, one run each (default "1 10 100")
  --rounds N          rounds; each round runs both images (default 3)
  --events FILE       JSONL events to import instead of generated ones
                      (needs at least N x the largest batch lines; ids must be
                      unique and not already in a database)
  --keep              keep the databases and events afterwards
EOF
}

old_image= new_image= scratch= strfry_path= commits=2000 batches="1 10 100" rounds=3 events_file= keep=0
while [ $# -gt 0 ]; do
    case "$1" in
        --old-image) old_image=$2; shift 2 ;;
        --new-image) new_image=$2; shift 2 ;;
        --scratch) scratch=$2; shift 2 ;;
        --strfry) strfry_path=$2; shift 2 ;;
        --commits) commits=$2; shift 2 ;;
        --batches) batches=$2; shift 2 ;;
        --rounds) rounds=$2; shift 2 ;;
        --events) events_file=$2; shift 2 ;;
        --keep) keep=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done
[ -n "$old_image" ] && [ -n "$new_image" ] && [ -n "$scratch" ] || { usage >&2; exit 2; }
[ -d "$scratch" ] || { echo "--scratch $scratch: not a directory" >&2; exit 2; }
if [ -e "$scratch/data.mdb" ] || [ -e "$scratch/lock.mdb" ]; then
    echo "--scratch $scratch contains an LMDB database; give an empty directory next to it instead" >&2
    exit 2
fi

scratch=$(cd "$scratch" && pwd)
work="$scratch/metasync-$(date +%Y%m%d-%H%M%S)"
mkdir "$work"
# write the files as the caller: with rootless docker, container root is the caller
user_opt=(--user "$(id -u):$(id -g)")
if docker info -f '{{.SecurityOptions}}' 2>/dev/null | grep rootless >/dev/null; then user_opt=(); fi
max_batch=0
for b in $batches; do [ "$b" -gt "$max_batch" ] && max_batch=$b; done
need=$((commits * max_batch))

cleanup() {
    if [ "$keep" = 0 ]; then rm -rf "$work"; else echo "kept $work"; fi
}
trap cleanup EXIT

echo "work directory: $work"
echo "filesystem:"
df -hT "$work" | sed 's/^/  /'
if command -v findmnt >/dev/null; then findmnt -T "$work" -o SOURCE,FSTYPE,OPTIONS | sed 's/^/  /'; fi

# --- the strfry binary in each image ----------------------------------------

find_strfry() {
    local img=$1
    if [ -n "$strfry_path" ]; then echo "$strfry_path"; return; fi
    docker run --rm --network none --entrypoint sh "$img" -c 'command -v strfry || { [ -x /app/strfry ] && echo /app/strfry; }' | tail -1
}

declare -A bin
for img in "$old_image" "$new_image"; do
    bin[$img]=$(find_strfry "$img")
    [ -n "${bin[$img]}" ] || { echo "strfry not found in $img; pass --strfry PATH" >&2; exit 2; }
done

strfry_run() { # image, db subdir, args... (stdin passed through)
    local img=$1 db=$2; shift 2
    docker run --rm -i --network none ${user_opt[@]+"${user_opt[@]}"} -v "$work:/bench" \
        --entrypoint "${bin[$img]}" "$img" --config "/bench/$db.conf" "$@"
}

new_db() { # name: a fresh database directory and its config
    rm -rf "${work:?}/$1"
    mkdir "$work/$1"
    printf 'db = "/bench/%s/"\n\nrelay {\n    nofiles = 0\n}\n' "$1" > "$work/$1.conf"
}

echo
for img in "$old_image" "$new_image"; do
    new_db probe
    echo "$img (${bin[$img]}):"
    strfry_run "$img" probe --version 2>/dev/null | sed 's/^/  /' || true
    strfry_run "$img" probe info 2>/dev/null | sed 's/^/  /' || echo "  (strfry info failed)"
done
if ! strfry_run "$new_image" probe info 2>/dev/null | grep '^LMDB meta page sync: yes$' >/dev/null; then
    echo "warning: $new_image does not report \"LMDB meta page sync: yes\"; is it the fixed build?" >&2
fi
if strfry_run "$old_image" probe info 2>/dev/null | grep '^LMDB meta page sync: yes$' >/dev/null; then
    echo "warning: $old_image already syncs meta pages; the comparison measures nothing" >&2
fi

# --- events -------------------------------------------------------------------

events="$work/events.jsonl"
if [ -n "$events_file" ]; then
    head -n "$need" "$events_file" > "$events"
else
    echo
    echo "generating $need events..."
    # Synthetic kind 1 notes of about 450 bytes from 1000 authors. The ids
    # are random, not hashes, and the signatures are not valid: imported
    # with --no-verify.
    head -c $((need * 32)) /dev/urandom | od -An -v -tx1 -w32 | tr -d ' ' | \
    awk -v now="$(date +%s)" '
        BEGIN { srand(1); for (i = 0; i < 1000; i++) { k = ""; for (j = 0; j < 16; j++) k = k sprintf("%04x", int(rand() * 65536)); pk[i] = k }
                sig = ""; for (j = 0; j < 128; j++) sig = sig "0";
                filler = ""; while (length(filler) < 300) filler = filler "lorem ipsum dolor sit amet " }
        { printf("{\"id\":\"%s\",\"pubkey\":\"%s\",\"created_at\":%d,\"kind\":1,\"tags\":[[\"t\",\"bench\"]],\"content\":\"note %d %s\",\"sig\":\"%s\"}\n",
                 $1, pk[NR % 1000], now - (NR % 86400), NR, filler, sig) }' > "$events"
fi
have=$(wc -l < "$events")
[ "$have" -ge "$need" ] || { echo "need $need events, have $have" >&2; exit 2; }

# --- runs -----------------------------------------------------------------------

now_ns() { date +%s%N; }

results="$work/results.csv"
echo "round,image,batch,events,commits,ms_wall,ms_import" > "$results"
total_runs=$((rounds * 2 * $(wc -w <<< "$batches")))
run_no=0
echo
for r in $(seq 1 "$rounds"); do
    # alternate the order of the images between rounds
    if [ $((r % 2)) = 1 ]; then order=("$old_image" "$new_image"); else order=("$new_image" "$old_image"); fi
    for b in $batches; do
        n=$((commits * b))
        for img in "${order[@]}"; do
            run_no=$((run_no + 1))
            label=$([ "$img" = "$old_image" ] && echo old || echo new)
            new_db run
            sync -f "$work" 2>/dev/null || sync
            t0=$(now_ns)
            head -n "$n" "$events" | strfry_run "$img" run import --no-verify --write-batch="$b" --debounce-millis=0 >/dev/null 2>"$work/run.log" \
                || { echo "import failed:"; tail -20 "$work/run.log"; exit 1; }
            t1=$(now_ns)
            ms=$(( (t1 - t0) / 1000000 ))
            c=$(grep -c '\] *INFO| Committed ' "$work/run.log" || true)
            [ "$c" -gt 0 ] || { echo "no commits in the import log:"; tail -20 "$work/run.log"; exit 1; }
            # time inside strfry: from its warning about --no-verify (before the
            # first event is read) to the last commit, by the uptime in the log
            net=$(awk '/WARN\| not verifying/ && !s { s = $0 } /INFO\| Committed / { e = $0 }
                       function up(l) { sub(/^[^(]*\( */, "", l); sub(/s\).*/, "", l); return l + 0 }
                       END { printf("%d", (up(e) - up(s)) * 1000 + 0.5) }' "$work/run.log")
            [ "$net" -gt 0 ] || net=1
            echo "$r,$label,$b,$n,$c,$ms,$net" >> "$results"
            printf '[%d/%d] round %d %-3s batch %-4d %7d events %6d commits %7d ms\n' "$run_no" "$total_runs" "$r" "$label" "$b" "$n" "$c" "$net"
        done
    done
done
rm -rf "${work:?}/run" "$work/empty" "$work/probe"

# --- summary --------------------------------------------------------------------

echo
echo "median over $rounds rounds. Times are measured inside strfry (its log), commits are"
echo "counted from the log (a commit takes whatever is queued, up to the batch size);"
echo "new/old is the ratio of the import times:"
echo
median() { sort -g | awk '{ a[NR] = $1 } END { print (NR % 2) ? a[(NR + 1) / 2] : (a[NR / 2] + a[NR / 2 + 1]) / 2 }'; }
col() { # image, batch, awk expression over the CSV fields: one value per run
    awk -F, -v i="$1" -v b="$2" '$2 == i && $3 == b { print '"$3"' }' "$results"
}
printf '%-6s %9s %10s %10s %14s %14s %10s %10s %8s\n' batch events "old cmts" "new cmts" "old ms/commit" "new ms/commit" "old ev/s" "new ev/s" "new/old"
for b in $batches; do
    n=$((commits * b))
    oc=$(col old "$b" '$5' | median); nc=$(col new "$b" '$5' | median)
    om=$(col old "$b" '$7 / $5' | median); nm=$(col new "$b" '$7 / $5' | median)
    ot=$(col old "$b" '$7' | median); nt=$(col new "$b" '$7' | median)
    awk -v b="$b" -v n="$n" -v oc="$oc" -v nc="$nc" -v om="$om" -v nm="$nm" -v ot="$ot" -v nt="$nt" \
        'BEGIN { printf("%-6s %9d %10d %10d %14.3f %14.3f %10.0f %10.0f %8.2f\n", b, n, oc, nc, om, nm, n * 1000 / ot, n * 1000 / nt, nt / ot) }'
done
echo
echo "raw results: $results (removed at exit unless --keep)"
