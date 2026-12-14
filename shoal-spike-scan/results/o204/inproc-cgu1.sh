#!/bin/sh
# O204's in-process A/B again, both sides built at one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1, each into
# its wt-*/target-cgu1): what_a_count_of_small_partitions_costs, the harness's commit (A, wt-before) against O204
# (B, wt-after), four rounds a side in the order A B B A B A A B, the data directory wiped before each run, two
# shards on cpus 8 and 9 and the client on 12 to 14. Europa's tmdb node is stopped by whoever runs this, and
# reef.service is never touched. Run from a shell whose locked memory is unlimited (run-inproc-cgu1.sh).
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o204-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o204/inproc-cgu1}
DATA=/optane/o204
mkdir -p "$OUT"
# each side's test binary, as its build named it
bin_of() {
    sed -n 's/.*Executable tests\/scan_aggregates.rs (\(.*\))/\1/p' "$AB/build-inproc-cgu1-$1.log" | tail -1
}
A="$AB/wt-before/$(bin_of wt-before)"
B="$AB/wt-after/$(bin_of wt-after)"
[ -x "$A" ] && [ -x "$B" ] || { echo "a side's binary is missing: $A $B"; exit 1; }
n=0
for side in A B B A B A A B; do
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
