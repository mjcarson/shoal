#!/bin/sh
# I453 on a Zen1 lab host (2026-12-08): copied there as host.sh into DIR beside the znver1 drivers i453-a (the tree
# before, 44a486ae) and i453-b (the fix) and conf.yml, it runs every arm ROUNDS times on each side, side a first in odd
# rounds and b first in even ones, each run on a wiped /opt/shoal, the node's shards on cpus 2 and 4 (exclude_cores
# [0, 3]) and its client on 6 and 7, locked memory unlimited, the tmdb node stopped and the governor at performance,
# both put back on every way out. A run is one shoal-workload arm at full scale, which writes its figures as json.
# report.py reads the runs it writes.
set -u
DIR=${DIR:-/var/tmp/i453}
ROUNDS=${ROUNDS:-4}
ARMS=${ARMS:-"macro/insert_unsorted macro/get_resident macro/get_archived macro/fanout/evicted/64 macro/grid/unsorted/r50/1024 macro/grid/sorted/r50/1024"}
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
sha256sum "$DIR/i453-a" "$DIR/i453-b"
round=1
while [ "$round" -le "$ROUNDS" ]; do
    if [ $((round % 2)) -eq 1 ]; then sides="a b"; else sides="b a"; fi
    for arm in $ARMS; do
        name=$(echo "$arm" | tr '/' '_')
        for side in $sides; do
            sudo rm -rf /opt/shoal/*
            echo "== $(date -u +%FT%TZ) round $round side $side arm $arm"
            MIMALLOC_PURGE_DELAY=100 taskset -c 6,7 "$DIR/i453-$side" run --id "$arm" --conf "$DIR/conf.yml" \
                --port 12453 --label "i453-$side-r$round" --json "$DIR/runs/r$round-$side-$name.json" \
                > "$DIR/runs/r$round-$side-$name.log" 2>&1 \
                || echo "   failed: $(tail -2 "$DIR/runs/r$round-$side-$name.log")"
        done
    done
    round=$((round + 1))
done
echo "== $(date -u +%FT%TZ) done"
