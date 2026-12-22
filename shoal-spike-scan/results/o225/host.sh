#!/bin/sh
# O225's in-process timing on one lab host (item 487's script, for page_holds): a Zen1 look of an archived record,
# from one release test binary of `shoal/tests/page_holds.rs` built for znver1, its walk path at each record bound and
# poll budget, the bounds' and budgets' order reversed on even rounds. Each run is page_holds' fresh standalone node of
# one shard on DATA, one archived 64 MiB partition's walk pages back to back beside a resident cell's gets. The host's
# tmdb node, the maintenance timers and the governor are held for the runs and put back on every way out, every change
# written to host-changes.txt; reef.service is never touched. Run on the host in a unit, from its directory:
#
#   sudo systemd-run --unit=o225 --collect -p User=$(id -un) -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
#       --setenv=DIR=/var/tmp/o225 --setenv=ROUNDS=4 --setenv=NAME=titan sh /var/tmp/o225/host.sh
#
# BIN names the binary in DIR, or BINS a comma list of binaries in DIR run one after the other in every round, their
# order reversed on even rounds (O225's fix: BINS=before,after), each run's output named by its binary; DATA is a directory on the host's fast filesystem (/xfs on titan and hyperion, /optane
# on europa), emptied before each run and removed at the end. EXCLUDE is the physical cores the shard keeps off, which
# places it (0,1 puts it on core 2, cpu 4, on titan and hyperion); HARNESS is the cpus the harness runs on.
set -u
DIR=${DIR:-/var/tmp/o225}
BIN=${BIN:-page_holds}
BINS=${BINS:-$BIN}
ROUNDS=${ROUNDS:-4}
NAME=${NAME:-runs}
DATA=${DATA:-/xfs/o225}
BOUNDS=${BOUNDS:-1024,256}
BUDGETS=${BUDGETS:-40,0}
PATHS=${PATHS:-walk}
SECS=${SECS:-8}
EXCLUDE=${EXCLUDE:-0,1}
HARNESS=${HARNESS:-6,7}
OUT=$DIR/out/$NAME
mkdir -p "$OUT"
host=$(hostname -s)
# a line in the host's record of what was changed on it
change() {
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $host: $1" >> "$OUT/host-changes.txt"
}
# a comma list in the opposite order
reversed() {
    echo "$1" | tr ',' '\n' | sed '1!G;h;$!d' | paste -sd, -
}
was=$(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# the governor, the timers and the node put back as they were found, the data removed
restore() {
    trap - EXIT INT TERM
    rm -rf "$DATA"
    sudo -n cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    if [ "$node" = active ]; then
        sudo -n systemctl start shoal-tmdb
    fi
    change "governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor); timers started; shoal-tmdb $(systemctl is-active shoal-tmdb); reef $(systemctl is-active reef 2>/dev/null || echo absent)"
}
# every binary there, and each one's digest recorded
for bin in $(echo "$BINS" | tr ',' ' '); do
    [ -x "$DIR/$bin" ] || { echo "no binary $DIR/$bin"; exit 1; }
    echo "$bin $(sha256sum "$DIR/$bin" | cut -c1-16)" >> "$OUT/binaries.txt"
done
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
# no upgrade left running under the runs
while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
    sleep 10
done
sudo -n cpupower frequency-set -g performance > /dev/null
change "shoal-tmdb (was $node) and the timers stopped; governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor) (was $was)"
round=1
while [ "$round" -le "$ROUNDS" ]; do
    # the binaries, bounds and budgets in their order on odd rounds and reversed on even ones
    bins=$BINS
    bounds=$BOUNDS
    budgets=$BUDGETS
    if [ $((round % 2)) -eq 0 ]; then
        bins=$(reversed "$BINS")
        bounds=$(reversed "$BOUNDS")
        budgets=$(reversed "$BUDGETS")
    fi
    for bin in $(echo "$bins" | tr ',' ' '); do
        rm -rf "$DATA"; mkdir -p "$DATA"
        # a run of one binary is named as it was before BINS, a run of several by its binary too
        out="$OUT/r$round-$bounds-$budgets.txt"
        if [ "$BINS" != "$bin" ]; then
            out="$OUT/r$round-$bin-$bounds-$budgets.txt"
        fi
        SHOAL_PAGE_HOLD_DIR=$DATA SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 \
            PAGE_HOLD_PATHS=$PATHS PAGE_HOLD_BOUNDS=$bounds PAGE_HOLD_POLL_BUDGETS=$budgets PAGE_HOLD_SECS=$SECS \
            PAGE_HOLD_EXCLUDE_CORES=$EXCLUDE taskset -c "$HARNESS" "$DIR/$bin" --ignored --nocapture --exact \
            what_a_large_partitions_page_holds_its_shard_for > "$out" 2>&1
        code=$?
        echo "$(date -Is) round $round $bin bounds $bounds budgets $budgets exit $code" >> "$OUT/summary.txt"
    done
    round=$((round + 1))
done
