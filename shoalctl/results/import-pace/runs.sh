#!/bin/bash
# Import a file by each side in turn on a side cluster of its own, and keep what each import logged as it ended. Run on europa by
# lab.sh, which holds the hosts; it never touches the tmdb cluster's roots, reef's, or reef's core.
#
# Usage: runs.sh <fast|disk> <narrow rows> <wide rows> <pairs>
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE"
kind=$1 pairs=$4
# no rows of either kind is no run of it
[ "$2$3" = 00 ] && exit 0
export SHOAL_DEPLOY_HOME=$HERE/state SHOAL_BIN_DIR=$HERE/bin
out=$HERE/captures/$kind
mkdir -p "$out"
hosts="europa titan hyperion"
# the bucket's pool wants its directory there, owned by who the nodes run as
for host in $hosts; do
    root=/xfs; [ "$host" = europa ] && root=/optane
    on=; [ "$host" = europa ] || on="ssh $host"
    $on sudo install -d -o shoal "$root/shoal-import-$kind-pool"
done
bin/loader-B bootstrap -i "$kind.yml"
# a cluster whose logs are on disks elects its groups for minutes, and takes hardly a write until it has: nothing is counted until
# three small imports in a row were taken in under three seconds each
[ -s settle.csv ] || python3 -I rows.py narrow 5000 settle.csv
quick=0 began=$(date +%s)
while [ $quick -lt 3 ]; do
    [ $(($(date +%s) - began)) -lt 900 ] || { echo "$kind never settled" | tee -a "$out/runs.txt"; exit 1; }
    at=$(date +%s%3N)
    if XDG_STATE_HOME=$out/settling bin/loader-B tui -i "$kind.yml" -e "IMPORT '$HERE/settle.csv' INTO MovieByKeyword" > /dev/null 2>&1 \
        && [ $(($(date +%s%3N) - at)) -lt 3000 ]; then quick=$((quick + 1)); else quick=0; fi
    sleep 2
done
echo "$kind settled after $(($(date +%s) - began)) s" | tee -a "$out/runs.txt"
for table in narrow wide; do
    rows=$2 name=MovieByKeyword; [ $table = wide ] && rows=$3 && name=Movie
    [ "$rows" = 0 ] && continue
    file=$HERE/$table-$rows.csv
    [ -s "$file" ] || python3 -I rows.py $table "$rows" "$file"
    # one load that is not counted, so that every counted one replaces the same rows
    order="warm:B"
    for pair in $(seq 1 "$pairs"); do
        [ $((pair % 2)) = 1 ] && order="$order $pair:A $pair:B" || order="$order $pair:B $pair:A"
    done
    for run in $order; do
        side=${run#*:} round=${run%:*} home=$out/$table-$round-${run#*:}
        rm -rf "$home"; mkdir -p "$home/config"
        code=0
        XDG_CONFIG_HOME=$home/config XDG_STATE_HOME=$home/state taskset -c 12-14,28-30 \
            bin/loader-$side tui -i "$kind.yml" -e "IMPORT '$file' INTO $name" > "$home/said" 2>&1 || code=$?
        echo "$kind $table $round $side exit=$code $(grep -rh 'an import ended' "$home/state" | sed 's/.*an import ended//' | tr -d '"')" | tee -a "$out/runs.txt"
        # what the import wrote is flushed before the next begins
        sleep 5
    done
    bin/loader-B tui -i "$kind.yml" -e "SCAN COUNT(*) FROM $name" > "$out/$table-count" 2>&1 || true
    echo "$kind $table counted $(tr '\n' ' ' < "$out/$table-count") of $rows" | tee -a "$out/runs.txt"
done
bin/loader-B status -i "$kind.yml" > "$out/status" 2>&1 || true
# gone before the next kind's is made, so that no two share the hosts
bin/loader-B destroy -i "$kind.yml" --yes
