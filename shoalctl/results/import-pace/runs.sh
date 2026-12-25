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
# a bootstrap on disks can be refused for a version that moved under it, and is begun again from nothing
for try in 1 2 3 4; do
    bin/loader-B bootstrap -i "$kind.yml" && break
    [ $try -lt 4 ] || exit 1
    bin/loader-B destroy -i "$kind.yml" --yes
    for host in $hosts; do
        root=/xfs; [ "$host" = europa ] && root=/optane
        on=; [ "$host" = europa ] || on="ssh $host"
        $on sudo install -d -o shoal "$root/shoal-import-$kind-pool"
    done
done
# Wait until the cluster takes writes as it did when nothing had been asked of it: until three small imports in a row were taken in under
# three seconds each. One whose logs are on disks elects its groups for minutes after its start, and again once it was given more than it
# takes, and a run begun meanwhile would be of what came before it.
settle() {
    quick=0 began=$(date +%s)
    while [ $quick -lt 3 ]; do
        [ $(($(date +%s) - began)) -lt 900 ] || { echo "$kind never settled" | tee -a "$out/runs.txt"; exit 1; }
        at=$(date +%s%3N)
        if XDG_STATE_HOME=$out/settling bin/loader-B tui -i "$kind.yml" -e "IMPORT '$HERE/settle.csv' INTO MovieByKeyword" > /dev/null 2>&1 \
            && [ $(($(date +%s%3N) - at)) -lt 3000 ]; then quick=$((quick + 1)); else quick=0; fi
        sleep 2
    done
    echo $(($(date +%s) - began))
}
# what each host's disk did, once a second: the time, then sda's line of /proc/diskstats, then what the kernel has yet to write
if [ "$kind" = disk ]; then
    watch='while echo "$(date +%s) $(grep -w sda /proc/diskstats) $(grep -E "^(Dirty|Writeback):" /proc/meminfo | tr -s "\n " " ")"; do sleep 1; done'
    for host in $hosts; do
        if [ "$host" = europa ]; then bash -c "$watch" > "$out/sda-$host.txt" & else ssh "$host" "$watch" > "$out/sda-$host.txt" & fi
        watchers="${watchers:-} $!"
    done
    trap 'kill $watchers 2>/dev/null || true' EXIT
fi
[ -s settle.csv ] || python3 -I rows.py narrow 5000 settle.csv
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
        rm -rf "$home"; mkdir -p "$home/config/shoal"
        # each round of the pace is in the log of a run made with LOG=debug, which none that is compared is
        [ -z "${LOG:-}" ] || printf 'shoalctl: {log_level: %s}\n' "$LOG" > "$home/config/shoal/config.yaml"
        settled=$(settle)
        code=0
        XDG_CONFIG_HOME=$home/config XDG_STATE_HOME=$home/state taskset -c 12-14,28-30 \
            bin/loader-$side tui -i "$kind.yml" -e "IMPORT '$file' INTO $name" > "$home/said" 2>&1 || code=$?
        echo "$kind $table $round $side settled=$settled exit=$code $(grep -rh 'an import ended' "$home/state" | sed 's/.*an import ended//' | tr -d '"')" | tee -a "$out/runs.txt"
    done
    bin/loader-B tui -i "$kind.yml" -e "SCAN COUNT(*) FROM $name" > "$out/$table-count" 2>&1 || true
    echo "$kind $table counted $(tr '\n' ' ' < "$out/$table-count") of $rows" | tee -a "$out/runs.txt"
done
bin/loader-B status -i "$kind.yml" > "$out/status" 2>&1 || true
# gone before the next kind's is made, so that no two share the hosts
bin/loader-B destroy -i "$kind.yml" --yes
