#!/bin/sh
# O212's profiles: one whole run of what_a_merge_costs (scan_cpu) under perf for each side, on mimalloc, the shard's
# cpu's cycles in user and kernel both, sampled at 1 kHz with their stacks walked by frame pointers and stamped on
# CLOCK_MONOTONIC (-k mono), so O189's perf-groups.py puts each sample in the run its JSON line names and counts the
# thread clock's system calls among the kernel's ("clock syscall"). Each binary is its side's built with frame pointers
# and line tables (build.sh, target-prof-fp). The shard is on cpu 8, the client on 12 to 14, the data directory wiped
# before each run. Europa's perf_event_paranoid is 4, so perf runs under sudo and the harness as the user. Europa's tmdb
# node is stopped by whoever runs this, and reef.service is never touched.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o212-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o212/profile}
DATA=/optane/o212
mkdir -p "$OUT"
for side in a b; do
    # the side's profiling binary, as its build named it
    bin=$AB/wt-$side/$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-prof-fp-wt-$side.log" | tail -1)
    [ -x "$bin" ] || { echo "side $side's profiling binary is missing: $bin"; exit 1; }
    rm -rf "$DATA"
    mkdir -p "$DATA"
    # cpu 8 alone, the shard's, so no other thread's stacks fill the profile
    sudo -n perf record -C 8 -e cycles -F 1000 --call-graph fp -k mono -o "$OUT/prof-$side.data" -- \
        sudo -n -u mcarson env SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O189_DIR=$DATA \
        SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$bin" --ignored --nocapture --exact what_a_merge_costs > "$OUT/prof-$side-runs.txt" 2>&1
    echo "side $side perf exit $?"
    sudo -n chown mcarson:mcarson "$OUT/prof-$side.data"
done
rm -rf "$DATA"
echo "every profile done"
