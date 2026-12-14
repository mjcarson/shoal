#!/bin/sh
# O204's third in-process A/B, for what side B's slow rounds waited on: what_a_count_of_small_partitions_costs
# printing its devices' waits and slowest run, the commit before with that harness cherry-picked (A, wt-before,
# babef75b, never merged) against O204 with it
# (B, wt-after, 5fad1501), six rounds a side in the order A B B A B A A B B A A B, the data directory wiped before each run, two
# shards on cpus 8 and 9 and the client on 12 to 14. Europa's tmdb node is stopped by whoever runs this, and
# reef.service is never touched. Run from a shell whose locked memory is unlimited (run-inproc-waits.sh).
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o204-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o204/inproc-waits}
DATA=/optane/o204
mkdir -p "$OUT"
# each side's test binary, as its build named it
bin_of() {
    sed -n 's/.*Executable tests\/scan_aggregates.rs (\(.*\))/\1/p' "$AB/build-inproc-waits-$1.log" | tail -1
}
A="$AB/wt-before/$(bin_of wt-before)"
B="$AB/wt-after/$(bin_of wt-after)"
[ -x "$A" ] && [ -x "$B" ] || { echo "a side's binary is missing: $A $B"; exit 1; }
n=0
for side in A B B A B A A B B A A B; do
    n=$((n + 1))
    bin=$A
    [ "$side" = B ] && bin=$B
    rm -rf "$DATA"
    mkdir -p "$DATA"
    SHOAL_AGGREGATE_DIR=$DATA SHOAL_AGGREGATE_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 "$bin" \
        --ignored --nocapture --exact what_a_count_of_small_partitions_costs > "$OUT/r$n-$side.txt" 2>&1
    echo "round $n side $side exit $?"
done
rm -rf "$DATA"
echo "every round done"
