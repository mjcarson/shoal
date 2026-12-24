#!/bin/sh
# O232's in-process A/B: what_a_body_in_partitions_costs (scan_cpu), side A (wt-a, 41f08e92, the harness) against side B
# (wt-b, the candidate), both built as one codegen unit (build-a.sh, build-b.sh), in the order ORDER (A B B A B A A B
# unless named). Each round runs its side on three allocators in turn, the order rotating by round:
#   mimalloc  stock mimalloc, as O206 measured, which judges the rule
#   node      mimalloc at a deployed node's setting: its purge MIMALLOC_PURGE_DELAY ms after a free (100), its collection
#             every MIMALLOC_GENERIC_COLLECT slow allocations (1,000,000) and its purge budget MIMALLOC_PURGE_BUDGET µs
#             (50)
#   system    the system's malloc
# The data directory is wiped before each run. The one shard is on cpu 8, the client on 12 to 14. Run it from
# run-inproc.sh, which raises locked memory and holds europa's tmdb node; reef.service is never touched. RESUME=1 keeps
# every run that finished.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o232-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o232/inproc-cgu1}
DATA=/optane/o232
ORDER=${ORDER:-A B B A B A A B}
mkdir -p "$OUT"
# each side's test binary, as its build named it
bin_of() {
    sed -n 's/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p' "$AB/build-$1.log" | tail -1
}
for side in A B; do
    [ -x "$(bin_of $side)" ] || { echo "side $side's scan_cpu binary is missing: $(bin_of $side)"; exit 1; }
done
n=0
for side in $ORDER; do
    n=$((n + 1))
    bin=$(bin_of "$side")
    # the allocators in turn, each first in a round in three
    case $((n % 3)) in
    1) order="mimalloc node system" ;;
    2) order="node system mimalloc" ;;
    *) order="system mimalloc node" ;;
    esac
    for alloc in $order; do
        out="$OUT/r$n-$side-$alloc.txt"
        # a run already taken is kept (RESUME=1)
        if [ "${RESUME:-0}" = 1 ] && grep -q "test result: ok" "$out" 2>/dev/null; then
            echo "round $n side $side $alloc kept"
            continue
        fi
        # the binary's allocator, and for a node's setting mimalloc's options
        case "$alloc" in
        mimalloc) chosen=mimalloc; MI="" ;;
        node) chosen=mimalloc; MI="MIMALLOC_PURGE_DELAY=100 MIMALLOC_GENERIC_COLLECT=1000000 MIMALLOC_PURGE_BUDGET=50" ;;
        *) chosen=system; MI="" ;;
        esac
        rm -rf "$DATA"
        mkdir -p "$DATA"
        # $MI is split into its assignments on purpose
        # shellcheck disable=SC2086
        env $MI SHOAL_SCAN_CPU_ALLOCATOR=$chosen SHOAL_O175_DIR=$DATA SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 \
            taskset -c 12-14 "$bin" --ignored --nocapture --exact what_a_body_in_partitions_costs > "$out" 2>&1
        echo "round $n side $side $alloc exit $?"
    done
done
rm -rf "$DATA"
echo "every round done"
