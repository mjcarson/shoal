#!/bin/sh
# O188's profile of side A: one whole run of what_an_encode_step_costs (scan_cpu) under perf, the shard's cpu's
# cycles sampled at 1 kHz with their stacks walked by frame pointers, so perf-groups.py can take the encode steps'
# samples apart from the captures', the merges' and the tasks' and split them by their leaf. The binary is side A's built
# as one codegen unit with line tables and frame pointers (CARGO_PROFILE_RELEASE_DEBUG=line-tables-only,
# RUSTFLAGS="-Ctarget-cpu=native -Cforce-frame-pointers=yes", target-prof-fp): DWARF unwinding (dwarf,8192 and
# dwarf,65528) came back with no frame or one or two for most samples of the shard's async polls. The shard is on cpu 8, the client
# on 12 to 14, the data directory wiped before the run. Europa's perf_event_paranoid is 4, so perf runs under sudo and
# the harness as the user. ALLOC names the allocator the harness runs on (system, the default, or mimalloc), and the
# profile and its runs are named by it. Europa's tmdb node is stopped by whoever runs this, and reef.service is never
# touched.
set -u
ALLOC=${ALLOC:-system}
AB=/home/mcarson/projects/claude/shoal/target/lab/o188-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o188/profile}
DATA=/optane/o188
mkdir -p "$OUT"
# side A's test binary, as its build named it
bin=$AB/wt-a/$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-prof-fp-wt-a.log" | tail -1)
[ -x "$bin" ] || { echo "side A's profiling binary is missing: $bin"; exit 1; }
rm -rf "$DATA"
mkdir -p "$DATA"
# cpu 8 alone, the shard's, so no other thread's stacks fill the profile
sudo -n perf record -C 8 -e cycles:u -F 1000 --call-graph fp -o "$AB/prof-a-$ALLOC.data" -- \
    sudo -n -u mcarson env SHOAL_SCAN_CPU_ALLOCATOR=$ALLOC SHOAL_O188_DIR=$DATA SHOAL_O188_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 "$bin" \
    --ignored --nocapture --exact what_an_encode_step_costs > "$OUT/prof-a-$ALLOC-runs.txt" 2>&1
echo "perf exit $?"
sudo -n chown mcarson:mcarson "$AB/prof-a-$ALLOC.data"
rm -rf "$DATA"
