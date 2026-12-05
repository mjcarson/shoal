#!/bin/sh
# O189's profile of side A: one whole run of what_a_merge_costs (scan_cpu) under perf, the shard's cpu's cycles in user
# and kernel both (O188 took cycles:u, which leaves out the reactor's share), sampled at 1 kHz with their stacks walked by
# frame pointers and stamped on CLOCK_MONOTONIC (-k mono), so perf-groups.py can put each sample in the run whose start
# and end its JSON line names, take the merges' and the wave readers' samples apart from the rest, and split the kernel's
# by what it did. The binary is side A's built as one codegen unit with line tables and frame pointers
# (target/lab/o189-ab/wt-a/target-prof-fp); DWARF unwinding leaves most of a shard's async polls with no frame (O188). The
# shard is on cpu 8, the client on 12 to 14, the data directory wiped before the run. Europa's perf_event_paranoid is 4,
# so perf runs under sudo and the harness as the user. ALLOC names the allocator the harness runs on (system, the default,
# or mimalloc), and the profile and its runs are named by it. Europa's tmdb node is stopped by whoever runs this, and
# reef.service is never touched.
set -u
ALLOC=${ALLOC:-system}
AB=/home/mcarson/projects/claude/shoal/target/lab/o189-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o189/profile}
DATA=/optane/o189
mkdir -p "$OUT"
# side A's profiling binary, as its build named it
bin=$AB/wt-a/$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-prof-fp-wt-a.log" | tail -1)
[ -x "$bin" ] || { echo "side A's profiling binary is missing: $bin"; exit 1; }
rm -rf "$DATA"
mkdir -p "$DATA"
# cpu 8 alone, the shard's, so no other thread's stacks fill the profile
sudo -n perf record -C 8 -e cycles -F 1000 --call-graph fp -k mono -o "$OUT/prof-a-$ALLOC.data" -- \
    sudo -n -u mcarson env SHOAL_SCAN_CPU_ALLOCATOR=$ALLOC SHOAL_O189_DIR=$DATA SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 \
    taskset -c 12-14 "$bin" --ignored --nocapture --exact what_a_merge_costs > "$OUT/prof-a-$ALLOC-runs.txt" 2>&1
echo "perf exit $?"
sudo -n chown mcarson:mcarson "$OUT/prof-a-$ALLOC.data"
rm -rf "$DATA"
