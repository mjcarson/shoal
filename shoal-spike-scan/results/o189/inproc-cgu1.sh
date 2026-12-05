#!/bin/sh
# O189's in-process A/B/C, every side built as one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1, each side
# in target-cgu1): what_a_merge_costs (scan_cpu), side A (wt-a, the harness), B (wt-b, fewer moves and allocations) and
# C (wt-c, B and the map's cursor stepped with no await), four rounds a side in the order A B C C B A B C A A C B. Each
# round runs its side on the system's allocator and on mimalloc, the two in turn and their order alternating by round,
# the data directory wiped before each run. The one shard is on cpu 8, the client on 12 to 14. Europa's tmdb node is
# stopped by whoever runs this, and reef.service is never touched.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o189-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o189/inproc-cgu1}
DATA=/optane/o189
mkdir -p "$OUT"
# each side's test binary, as its build named it
bin_of() {
    sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-cgu1-$1.log" | tail -1
}
for side in wt-a wt-b wt-c; do
    bin="$AB/$side/$(bin_of $side)"
    [ -x "$bin" ] || { echo "$side's scan_cpu binary is missing: $bin"; exit 1; }
done
n=0
for side in A B C C B A B C A A C B; do
    n=$((n + 1))
    case $side in A) wt=wt-a ;; B) wt=wt-b ;; C) wt=wt-c ;; esac
    # a round already taken is kept (RESUME=1)
    if [ "${RESUME:-0}" = 1 ] && grep -q "test result: ok" "$OUT/r$n-$side-system.txt" 2>/dev/null \
        && grep -q "test result: ok" "$OUT/r$n-$side-mimalloc.txt" 2>/dev/null; then
        echo "round $n side $side kept"
        continue
    fi
    # the allocators in turn, their order alternating by round
    allocators="system mimalloc"
    [ $((n % 2)) -eq 0 ] && allocators="mimalloc system"
    for alloc in $allocators; do
        rm -rf "$DATA"
        mkdir -p "$DATA"
        SHOAL_SCAN_CPU_ALLOCATOR=$alloc SHOAL_O189_DIR=$DATA SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
            "$AB/$wt/$(bin_of $wt)" --ignored --nocapture --exact what_a_merge_costs \
            > "$OUT/r$n-$side-$alloc.txt" 2>&1
        echo "round $n side $side $alloc exit $?"
    done
done
rm -rf "$DATA"
echo "every round done"
