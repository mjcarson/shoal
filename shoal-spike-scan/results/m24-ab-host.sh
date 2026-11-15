#!/bin/sh
# M24's reference cell before and after, on a Zen1 lab host (2026-11-12): copied there as host.sh into
# DIR beside the two znver1 builds of shoal-workload (`before`, `after`) and o156-conf.yml as conf.yml,
# it runs each arm of ARMS on each side ROUNDS times, `before` first in odd rounds and `after` first
# in even ones, each on a wiped /opt/shoal, the process's shards on cpus 2 and 4 (exclude_cores
# [0, 3]) and its client on 6 and 7, locked memory unlimited, the tmdb node stopped and the governor
# at performance, both put back on every way out. Every run is a few seconds, short of the 970 EVO's
# change of flush (Resolved #351). m24-ab-report.py reads the runs it writes.
set -u
DIR=${DIR:-/var/tmp/m24-ab}
ROUNDS=${ROUNDS:-8}
FROM=${FROM:-1}
SCALE=${SCALE:-full}
ARMS=${ARMS:-"macro/grid/unsorted/r50/1024 macro/grid/unsorted/r100/1024 macro/get_ephemeral"}
# the cpus a run may use: a cluster arm's control thread needs cpu 0 too, so it runs with CPUS=0,1,6,7 (M25)
CPUS=${CPUS:-6,7}
mkdir -p "$DIR/runs"
# say what this host was changed by and when
note() {
    echo "$(date -u +%FT%TZ) $(hostname): $1" >> "$DIR/host-changes.txt"
}
was=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# put the governor and the node back as they were found
restore() {
    trap - EXIT INT TERM
    sudo rm -rf /opt/shoal/*
    sudo cpupower frequency-set -g "$was" > /dev/null 2>&1
    note "governor $was"
    if [ "$node" = active ]; then
        sudo systemctl start shoal-tmdb
        note "shoal-tmdb started"
    fi
    echo "restored: governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb)"
}
trap restore EXIT
trap 'exit 1' INT TERM
sudo systemctl stop shoal-tmdb
note "shoal-tmdb stopped (was $node)"
sudo cpupower frequency-set -g performance > /dev/null
note "governor performance (was $was)"
sudo prlimit --pid $$ --memlock=unlimited:unlimited
sha256sum "$DIR/before" "$DIR/after"
round=$FROM
last=$((FROM + ROUNDS - 1))
while [ "$round" -le "$last" ]; do
    if [ $((round % 2)) -eq 1 ]; then sides="before after"; else sides="after before"; fi
    for id in $ARMS; do
        arm=$(echo "$id" | tr / _)
        for side in $sides; do
            out="$DIR/runs/r$round-$side-$arm"
            sudo rm -rf /opt/shoal/*
            echo "== $(date -u +%FT%TZ) round $round $side $id"
            taskset -c "$CPUS" "$DIR/$side" run --id "$id" --conf "$DIR/conf.yml" --scale "$SCALE" \
                --label "m24-ab-r$round" --json "$out.json" > "$out.log" 2>&1 &
            run=$!
            # once, where each of the run's threads is, to show the shards on cpus 2 and 4
            if [ "$round" -eq "$FROM" ]; then
                sleep 2
                ps -L -o psr,comm -p "$(pgrep -n -x "$side" || echo $run)" 2> /dev/null | sort | uniq -c > "$out.threads"
            fi
            wait $run || echo "   failed: $(tail -2 "$out.log")"
            # a shard that could not register its buffers wrote without them, which is another run
            if grep -q "registering buffers" "$out.log"; then echo "   unregistered buffers: $out.log"; fi
        done
    done
    round=$((round + 1))
done
echo "== $(date -u +%FT%TZ) done"
