#!/bin/sh
# I547's loop poll budget before and after, on a Zen1 lab host (2026-12-29): copied there as host.sh into DIR beside one
# znver1 build of shoal-workload at the fix's commit (`shoal-workload`) and its three confs, it runs each arm of ARMS on
# each side ROUNDS times: side `before` with `storage.loop_poll_budget: null` (the loop's queue's preempt timer alone,
# as before item 547), `after` at the default 100us, and `b250` at 250us. The sides' order is turned by round so each
# pair goes first in two rounds of four. Each run is on a wiped /opt/shoal, the process's shards on cpus 2 and 4
# (exclude_cores [0, 3]) and its client on 6 and 7 (a cluster arm's on 0, 1, 6 and 7, since its control thread needs
# cpu 0), locked memory unlimited, the tmdb node stopped and the governor at performance, both put back on every way
# out. Every run is a few seconds, short of the 970 EVO's change of flush (Resolved #351). The hold of one host's node
# alone stays under the tmdb cluster's 30 minute grace (item 508). m24-ab-report.py reads before against after.
set -u
DIR=${DIR:-/var/tmp/i547-ab}
OUT=${OUT:-$DIR/runs}
ROUNDS=${ROUNDS:-4}
FROM=${FROM:-1}
SCALE=${SCALE:-full}
ARMS=${ARMS:-"macro/insert_unsorted macro/grid/unsorted/r50/1024 macro/get_resident macro/cluster/overhead/nodes/1"}
mkdir -p "$OUT"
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
sha256sum "$DIR/shoal-workload" "$DIR"/conf-*.yml
round=$FROM
last=$((FROM + ROUNDS - 1))
while [ "$round" -le "$last" ]; do
    case $((round % 4)) in
        1) sides="before after b250" ;;
        2) sides="after before b250" ;;
        3) sides="b250 after before" ;;
        0) sides="b250 before after" ;;
    esac
    for id in $ARMS; do
        arm=$(echo "$id" | tr / _)
        case "$id" in
            */cluster/*) cpus=0,1,6,7 ;;
            *) cpus=6,7 ;;
        esac
        for side in $sides; do
            out="$OUT/r$round-$side-$arm"
            sudo rm -rf /opt/shoal/*
            echo "== $(date -u +%FT%TZ) round $round $side $id"
            taskset -c "$cpus" "$DIR/shoal-workload" run --id "$id" --conf "$DIR/conf-$side.yml" --scale "$SCALE" \
                --label "i547-ab-r$round" --json "$out.json" > "$out.log" 2>&1 &
            run=$!
            # once, where each of the run's threads is, to show the shards on cpus 2 and 4
            if [ "$round" -eq "$FROM" ] && [ "$side" = before ]; then
                sleep 1
                ps -L -o psr,comm -p "$run" 2> /dev/null | sort | uniq -c > "$out.threads"
            fi
            wait $run || echo "   failed: $(tail -2 "$out.log")"
            # a shard that could not register its buffers wrote without them, which is another run
            if grep -q "registering buffers" "$out.log"; then echo "   unregistered buffers: $out.log"; fi
        done
    done
    round=$((round + 1))
done
echo "== $(date -u +%FT%TZ) done"
