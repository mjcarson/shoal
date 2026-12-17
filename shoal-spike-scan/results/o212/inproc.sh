#!/bin/sh
# O212's in-process A/B: what_a_merge_costs (scan_cpu), side A (wt-a, f44ea802, the thread's clock at both ends of
# every page poll) and side B (wt-b, O212's commit, each page poll counted by its wall), each built as one codegen unit
# (build.sh), on mimalloc, the allocator a node program runs with. Eight rounds in the order A B B A B A A B, the data
# directory wiped before each run. Side B runs as a node does, its exact clock not asked for. The one shard is on cpu 8,
# the client on 12 to 14. Europa's tmdb node is stopped by whoever runs this, and reef.service is never touched.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o212-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o212/inproc}
DATA=/optane/o212
mkdir -p "$OUT"
# each side's test binary, as its build named it
bin_of() {
    sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-cgu1-$1.log" | tail -1
}
for side in wt-a wt-b; do
    bin="$AB/$side/$(bin_of $side)"
    [ -x "$bin" ] || { echo "$side's scan_cpu binary is missing: $bin"; exit 1; }
done
n=0
for side in A B B A B A A B; do
    n=$((n + 1))
    case $side in A) wt=wt-a ;; B) wt=wt-b ;; esac
    # a round already taken is kept (RESUME=1)
    if [ "${RESUME:-0}" = 1 ] && grep -q "test result: ok" "$OUT/r$n-$side-mimalloc.txt" 2>/dev/null; then
        echo "round $n side $side kept"
        continue
    fi
    rm -rf "$DATA"
    mkdir -p "$DATA"
    env -u SHOAL_EXACT_POLL_CPU SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O189_DIR=$DATA \
        SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$AB/$wt/$(bin_of $wt)" --ignored --nocapture --exact what_a_merge_costs > "$OUT/r$n-$side-mimalloc.txt" 2>&1
    echo "round $n side $side exit $?"
done
rm -rf "$DATA"
echo "every round done"
