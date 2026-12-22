#!/bin/sh
# O226: run the harness binaries given, in turn, a round at a time, the order reversed on even rounds
#
#   ROUNDS=3 OUT=/optane/o226-runs/<name> sh run.sh <bin> <bin> ...
#
# Each binary runs alone, its client under taskset (9-11 unless HARNESS says), the shard placed by the harness's
# exclude list. Each run's output is OUT/r<round>-<binary>.txt.
set -u
ROUNDS=${ROUNDS:-3}
OUT=${OUT:?OUT names the run directory}
HARNESS=${HARNESS:-9-11}
mkdir -p "$OUT"
round=1
while [ "$round" -le "$ROUNDS" ]; do
    bins="$*"
    if [ $((round % 2)) -eq 0 ]; then
        bins=$(echo "$*" | tr ' ' '\n' | sed '1!G;h;$!d' | tr '\n' ' ')
    fi
    for bin in $bins; do
        name=$(basename "$bin")
        taskset -c "$HARNESS" "$bin" archived_gets_timed --exact --nocapture --test-threads 1 > "$OUT/r$round-$name.txt" 2>&1
        echo "$(date -Is) round $round $name exit $?" >> "$OUT/summary.txt"
    done
    round=$((round + 1))
done
