#!/bin/sh
# I378 on a Zen1 lab host (2026-12-04): copied there as host.sh into DIR beside the znver1 drivers i378-a (95863904,
# the tree before) and i378-b (the fix) and conf.yml, it runs every update width ROUNDS times on each side, side a
# first in odd rounds and b first in even ones, each run on a wiped /opt/shoal, the node's shards on cpus 2 and 4
# (exclude_cores [0, 3]) and its client on 6 and 7, locked memory unlimited, the tmdb node stopped and the governor
# at performance, both put back on every way out. A run is 10,000 rows inserted at its width, 3 s of updates to
# warm, then SECONDS of 16 writers updating every row in turn, each update a fresh value of the width; it writes its
# figures as json. report.py reads the runs it writes.
set -u
DIR=${DIR:-/var/tmp/i378}
ROUNDS=${ROUNDS:-4}
SECONDS_RUN=${SECONDS_RUN:-20}
WIDTHS=${WIDTHS:-"64 1024 16384"}
mkdir -p "$DIR/runs"
was=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
restore() {
    sudo rm -rf /opt/shoal/*
    sudo cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo systemctl start shoal-tmdb
    echo "restored: governor $was, shoal-tmdb $(systemctl is-active shoal-tmdb)"
}
trap restore EXIT INT TERM
sudo systemctl stop shoal-tmdb
sudo cpupower frequency-set -g performance > /dev/null
sudo prlimit --pid $$ --memlock=unlimited:unlimited
echo "host $(hostname) kernel $(uname -r) governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)"
sha256sum "$DIR/i378-a" "$DIR/i378-b"
round=1
while [ "$round" -le "$ROUNDS" ]; do
    if [ $((round % 2)) -eq 1 ]; then sides="a b"; else sides="b a"; fi
    for width in $WIDTHS; do
        for side in $sides; do
            sudo rm -rf /opt/shoal/*
            echo "== $(date -u +%FT%TZ) round $round side $side width $width"
            MIMALLOC_PURGE_DELAY=100 taskset -c 6,7 "$DIR/i378-$side" --conf "$DIR/conf.yml" --width "$width" \
                --seconds "$SECONDS_RUN" --writers 16 --rows 10000 --json "$DIR/runs/r$round-$side-$width.json" \
                > "$DIR/runs/r$round-$side-$width.log" 2>&1 \
                || echo "   failed: $(tail -2 "$DIR/runs/r$round-$side-$width.log")"
        done
    done
    round=$((round + 1))
done
echo "== $(date -u +%FT%TZ) done"
