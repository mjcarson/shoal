#!/bin/sh
# X21's in-process legs on one lab host (docs/src/future-work/scans/spikes.md, X21): copied to the host as
# host.sh into DIR beside the spike's znver1 driver `x21`, and run there in a unit of its own by
# x21-lab.sh. Each run starts a cluster of one in the driver's own process on a scratch directory of the
# host's SSD (SSD) and its disk (HDD), measures one side and arm, prints one JSON line a record, and exits:
#
#   writes   insert100 and insert256 on the four sides (placed, off, on, probe), WRITE_ROUNDS rounds
#   mixes    rw50 and update100 on the four sides, MIX_ROUNDS rounds
#   timed    insert100 on and probe with each apply's index work timed, MIX_ROUNDS rounds
#   pages    the pages leg's four layouts (day ssd, day mixed, day disk, sensor mixed), PAGE_ROUNDS rounds
#
# Every side's order and every layout's turns by round. The tmdb node, the maintenance timers and the
# governor are held for the run and put back on every way out, and the scratch directories removed; every
# change is appended to DIR/host-changes.txt. Every run is short of the 970 EVO's change of flush with a
# rest between (Resolved #351); a pages leg's load runs past it, and its arms read.
set -u
DIR=${DIR:-/var/tmp/x21}
DRIVER=${DRIVER:-$DIR/x21}
SSD=${SSD:?the scratch directory on the SSD, an x21 one}
HDD=${HDD:?the scratch directory on the disk, an x21 one}
DEVICE=${DEVICE:-nvme0n1}
DISK=${DISK:-sda}
SHARDS=${SHARDS:-4}
EXCLUDE=${EXCLUDE:-12,13,14,15}
CLIENT=${CLIENT:-12,13,14,15}
LABEL=${LABEL:-$(hostname)}
MEMORY=${MEMORY:-6GiB}
REST=${REST:-20}
WRITE_ROUNDS=${WRITE_ROUNDS:-8}
MIX_ROUNDS=${MIX_ROUNDS:-4}
PAGE_ROUNDS=${PAGE_ROUNDS:-4}
LEGS=$(echo "${LEGS:-writes mixes timed pages}" | tr ',' ' ')
QF=
[ -n "${QUICK:-}" ] && QF=--quick && WRITE_ROUNDS=1 && MIX_ROUNDS=1 && PAGE_ROUNDS=1 && REST=2
# the allocator's purge delay every deployed node's unit runs with (shoaladm's ALLOCATOR_PURGE_DELAY_MS, item 353's
# fix), so the driver's node frees and faults memory as a node does, not inside its steps; X21 ran at 100 ms.
# M27's first step (2026-11-20): at 100 ms a shard returns what it freed in bursts of dozens of ranges, up to 64 MiB
# and 3.7 ms a burst, inside whatever poll frees as the delay runs out (O195), so M27's last rerun ran every side with
# the purge off (-1), which a deployed node may not (Resolved #149); PURGE_DELAY=100 runs X21's
export MIMALLOC_PURGE_DELAY=${PURGE_DELAY:--1}
# M27's first step (2026-11-20): mimalloc walks a thread's whole heap every GENERIC_COLLECT of its slow allocations, 10,000
# by default, about 600 µs a walk on a loaded shard and some thirty walks a second, landing in whatever poll allocates
# (O194); every side of M27's rerun ran at the ceiling, 1,000,000, which deployed nodes do not set yet
export MIMALLOC_GENERIC_COLLECT=${GENERIC_COLLECT:-1000000}
OUTDIR=$DIR/runs
mkdir -p "$OUTDIR"
case $SSD in *x21*) ;; *) echo "SSD=$SSD is not an x21 scratch directory" >&2; exit 1 ;; esac
case $HDD in *x21*) ;; *) echo "HDD=$HDD is not an x21 scratch directory" >&2; exit 1 ;; esac

# say what this host was changed by and when
note() {
    echo "$(date -u +%FT%TZ) $(hostname): $1" >> "$DIR/host-changes.txt"
}

was=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# the governor, the timers and the node put back as they were found, the scratch directories removed
restore() {
    trap - EXIT INT TERM
    sudo rm -rf "$SSD" "$HDD"
    note "$SSD and $HDD removed"
    sudo cpupower frequency-set -g "$was" > /dev/null 2>&1
    note "governor $was"
    sudo systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    note "e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer started"
    if [ "$node" = active ]; then
        sudo systemctl start shoal-tmdb
        note "shoal-tmdb started"
    fi
    echo "restored: governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb)"
}
trap restore EXIT
trap 'exit 1' INT TERM
sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
note "shoal-tmdb (was $node), e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped"
# no upgrade left running under the run
while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
    sleep 10
done
sudo cpupower frequency-set -g performance > /dev/null
note "governor performance (was $was)"
sudo mkdir -p "$SSD" "$HDD" && sudo chown "$(id -un):$(id -gn)" "$SSD" "$HDD"
note "$SSD and $HDD made"

# the four sides in a round's order: forward in odd rounds, back in even ones
sides() {
    if [ $(($1 % 2)) -eq 1 ]; then echo "placed off on probe"; else echo "probe on off placed"; fi
}

# a pages leg's layout by its number: how its rows were loaded and where its roots are
combo() {
    case $1 in
        0) echo "day ssd" ;;
        1) echo "day mixed" ;;
        2) echo "day disk" ;;
        *) echo "sensor mixed" ;;
    esac
}

# one run of the driver, its record appended to its file, stopped by name if it fails
run() {
    rn_out=$1; shift
    echo "== $(date -u +%FT%TZ) $*"
    df --output=pcent / "$SSD" "$HDD" | tail -n +2 | tr -d ' %' | while read -r rn_used; do
        [ "$rn_used" -lt 90 ] || { echo "a root is ${rn_used}% full" >&2; exit 1; }
    done || exit 1
    "$DRIVER" "$@" --device "$DEVICE" --shards "$SHARDS" --exclude-cores "$EXCLUDE" --client-cpus "$CLIENT" \
        --memory "$MEMORY" --label "$LABEL" $QF >> "$OUTDIR/$rn_out.jsonl" || { echo "failed: $*" >&2; exit 1; }
    sleep "$REST"
}

for leg in $LEGS; do
    case $leg in
        writes)
            r=1
            while [ $r -le "$WRITE_ROUNDS" ]; do
                for arm in insert100 insert256; do
                    for side in $(sides $r); do
                        run "writes-$arm" writes --dir "$SSD/w" --side "$side" --arm "$arm" --round $r
                    done
                done
                r=$((r + 1))
            done ;;
        mixes)
            r=1
            while [ $r -le "$MIX_ROUNDS" ]; do
                for arm in rw50 update100; do
                    for side in $(sides $r); do
                        run "writes-$arm" writes --dir "$SSD/w" --side "$side" --arm "$arm" --round $r
                    done
                done
                r=$((r + 1))
            done ;;
        timed)
            r=1
            while [ $r -le "$MIX_ROUNDS" ]; do
                for side in on probe; do
                    run "timed-insert100" writes --dir "$SSD/w" --side "$side" --arm insert100 --round $r --timed
                done
                r=$((r + 1))
            done ;;
        pages)
            r=1
            while [ $r -le "$PAGE_ROUNDS" ]; do
                # the four layouts, the first turned by the round so none always runs first
                i=0
                while [ $i -lt 4 ]; do
                    set -- $(combo $(( (r - 1 + i) % 4 )))
                    run "pages-$1-$2" pages --dir "$SSD/p" --disk-dir "$HDD/p" --disk-device "$DISK" \
                        --layout "$1" --place "$2" --round $r
                    i=$((i + 1))
                done
                r=$((r + 1))
            done ;;
        *) echo "no leg $leg" >&2; exit 1 ;;
    esac
done
echo "== $(date -u +%FT%TZ) every leg done"
