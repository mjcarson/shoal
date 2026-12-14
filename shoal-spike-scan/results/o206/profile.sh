#!/bin/sh
# O206's placement, on side A (wt-a, the harness's commit) alone, nothing built for it yet:
# 1. today's gap: what_a_body_in_partitions_costs (scan_cpu) once on mimalloc and once on the system's malloc, the
#    binary built as one codegen unit as an A/B builds it (target-cgu1), since O176 to O205 landed after O175's figures;
# 2. the profile: the same test on each allocator again under perf, the binary with line tables and frame pointers
#    (target-prof-fp), the shard's cpu's cycles in user and kernel both, sampled at 4 kHz with their stacks walked by
#    frame pointers and stamped on CLOCK_MONOTONIC (-k mono), so perf-groups.py puts each sample in the run whose JSON
#    line names its start and end.
# The one shard is on cpu 8 (SHOAL_O175_EXCLUDE_CORES), the client on 12 to 14, storage on the Optane, the data
# directory wiped before each run. Europa's perf_event_paranoid is 4, so perf runs under sudo and the harness as the
# user. Run it from run-profile.sh, which raises locked memory and holds europa's tmdb node; reef.service is never
# touched.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o206-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o206/profile}
DATA=/optane/o206
mkdir -p "$OUT"
# a build's test binary, as its log named it
bin_of() {
    echo "$AB/wt-a/$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-$1-wt-a.log" | tail -1)"
}
cgu1=$(bin_of cgu1)
fp=$(bin_of prof-fp)
for bin in "$cgu1" "$fp"; do
    [ -x "$bin" ] || { echo "a side A binary is missing: $bin"; exit 1; }
done
# today's gap, mimalloc first
for alloc in mimalloc system; do
    rm -rf "$DATA"
    mkdir -p "$DATA"
    SHOAL_SCAN_CPU_ALLOCATOR=$alloc SHOAL_O175_DIR=$DATA SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$cgu1" --ignored --nocapture --exact what_a_body_in_partitions_costs > "$OUT/gap-a-$alloc.txt" 2>&1
    echo "gap $alloc exit $?"
done
# the profile, cpu 8 alone, the shard's, so no other thread's stacks fill it
for alloc in mimalloc system; do
    rm -rf "$DATA"
    mkdir -p "$DATA"
    sudo -n perf record -C 8 -e cycles -F 4000 --call-graph fp -k mono -o "$OUT/prof-a-$alloc.data" -- \
        sudo -n -u mcarson env SHOAL_SCAN_CPU_ALLOCATOR=$alloc SHOAL_O175_DIR=$DATA \
        SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$fp" --ignored --nocapture --exact what_a_body_in_partitions_costs > "$OUT/prof-a-$alloc-runs.txt" 2>&1
    echo "perf $alloc exit $?"
    sudo -n chown mcarson:mcarson "$OUT/prof-a-$alloc.data"
done
rm -rf "$DATA"
echo "every run done"
