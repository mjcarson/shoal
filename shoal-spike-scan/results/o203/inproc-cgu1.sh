#!/bin/sh
# O203's in-process A/B again, both sides built at one codegen unit: what_an_aggregate_costs_beside_a_scan_of_rows, the commit before (A, wt-before)
# against O203 (B, wt-after), the harness's sorted gets on both sides, four rounds a side in the order A B B A B A A B, the data directory wiped
# before each run, two shards on cpus 8 and 9 and the client on 12 to 14. Europa's tmdb node is stopped
# by whoever runs this, and reef.service is never touched.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o203-ab
OUT=$AB/inproc-cgu1
DATA=/optane/o203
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
        --ignored --nocapture --exact what_an_aggregate_costs_beside_a_scan_of_rows > "$OUT/r$n-$side.txt" 2>&1
    echo "round $n side $side exit $?"
done
rm -rf "$DATA"
echo "every round done"
