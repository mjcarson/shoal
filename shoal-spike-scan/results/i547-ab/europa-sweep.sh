#!/bin/bash
# I547's europa sweep (2026-12-29): each arm at each loop poll budget, ROUNDS rounds, the budgets' order turned by round,
# every run on a wiped /optane/i547-sweep, the shards on cores 8 and 9 and the client on cores 12 and 13. A guide to the
# default only: europa's tmdb node runs beside it, and the A/B that is quoted is the lab's
set -u
LAB=${LAB:-target/lab/i547}
BIN=${BIN:-/optane/shoal-target/release/shoal-workload}
ROUNDS=${ROUNDS:-2}
ARMS=${ARMS:-"macro/insert_unsorted macro/grid/unsorted/r50/1024 macro/get_resident"}
mkdir -p "$LAB/sweep"
for round in $(seq "${FROM:-1}" "$ROUNDS"); do
    case $((round % 4)) in
        1) budgets="null 100 250 500" ;;
        2) budgets="500 250 100 null" ;;
        3) budgets="250 null 500 100" ;;
        0) budgets="100 500 null 250" ;;
    esac
    for id in $ARMS; do
        arm=$(echo "$id" | tr / _)
        for budget in $budgets; do
            out="$LAB/sweep/r$round-$budget-$arm"
            find /optane/i547-sweep -mindepth 1 -delete
            echo "== $(date -u +%FT%TZ) round $round budget $budget $id"
            taskset -c 12,13,28,29 "$BIN" run --id "$id" --conf "$LAB/conf-$budget.yml" --scale full --port 14700 \
                --label "i547-sweep-r$round" --json "$out.json" > "$out.log" 2>&1 &
            run=$!
            if [ "$round" -eq 1 ] && [ "$budget" = null ]; then
                sleep 4
                ps -L -o psr,comm -p "$run" 2> /dev/null | sort | uniq -c > "$out.threads"
            fi
            wait $run || echo "   failed: $(tail -2 "$out.log")"
            if grep -q "registering buffers" "$out.log"; then echo "   unregistered buffers: $out.log"; fi
        done
    done
done
find /optane/i547-sweep -mindepth 1 -delete
echo "== $(date -u +%FT%TZ) done"
