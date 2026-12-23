#!/bin/sh
# O226's in-process timing on one lab host (O225's host.sh, for archived_gets_timed): a get of 1,000 archived
# one-row partitions on one shard, timed a get at a time, from release binaries of the harness (the README's source)
# built for znver1, run one after the other in every round, their order reversed on even rounds. Each run is the
# harness's own standalone node of one shard on DATA. The host's tmdb node, the maintenance timers and the governor
# are held for the runs and put back on every way out, every change written to host-changes.txt; reef.service is
# never touched. Run on the host in a unit, from its directory:
#
#   sudo systemd-run --unit=o226 --collect -p User=$(id -un) -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
#       --setenv=DIR=/var/tmp/o226 --setenv=ROUNDS=4 --setenv=NAME=titan --setenv=BINS=r338,head,fix \
#       sh /var/tmp/o226/host.sh
#
# BINS is a comma list of binaries in DIR, each run's output named by its binary; DATA is a directory on the host's
# fast filesystem (/xfs on titan and hyperion), emptied before each run and removed at the end. EXCLUDE is the
# physical cores the shard keeps off, which places it (0,1 puts it on core 2, cpu 4, on titan and hyperion); HARNESS
# is the cpus the harness's client runs on.
set -u
DIR=${DIR:-/var/tmp/o226}
BINS=${BINS:-r338,head,fix}
ROUNDS=${ROUNDS:-4}
NAME=${NAME:-runs}
DATA=${DATA:-/xfs/o226}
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
    # the binaries in their order on odd rounds and reversed on even ones
    bins=$BINS
    if [ $((round % 2)) -eq 0 ]; then
        bins=$(reversed "$BINS")
    fi
    for bin in $(echo "$bins" | tr ',' ' '); do
        rm -rf "$DATA"; mkdir -p "$DATA"
        O226_DIR=$DATA O226_EXCLUDE_CORES=$EXCLUDE taskset -c "$HARNESS" "$DIR/$bin" archived_gets_timed --exact \
            --nocapture --test-threads 1 > "$OUT/r$round-$bin.txt" 2>&1
        code=$?
        echo "$(date -Is) round $round $bin exit $code" >> "$OUT/summary.txt"
    done
    round=$((round + 1))
done
