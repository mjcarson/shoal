#!/bin/sh
# O189's side A in release, without perf: one whole run of what_a_merge_costs (scan_cpu) on each allocator, the system's
# and mimalloc, side A built as one codegen unit (target/lab/o189-ab/wt-a/target-cgu1). The one shard is on cpu 8 and the
# client on 12 to 14, the data directory on the Optane wiped before each run. Europa's tmdb node is stopped by whoever runs
# this, and reef.service is never touched.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o189-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o189/a-release}
DATA=/optane/o189
mkdir -p "$OUT"
# side A's test binary, as its build named it
bin=$AB/wt-a/$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-cgu1-wt-a.log" | tail -1)
[ -x "$bin" ] || { echo "side A's scan_cpu binary is missing: $bin"; exit 1; }
for alloc in system mimalloc; do
    rm -rf "$DATA"
    mkdir -p "$DATA"
    SHOAL_SCAN_CPU_ALLOCATOR=$alloc SHOAL_O189_DIR=$DATA SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$bin" --ignored --nocapture --exact what_a_merge_costs > "$OUT/a-$alloc.txt" 2>&1
    echo "side A $alloc exit $?"
done
rm -rf "$DATA"
