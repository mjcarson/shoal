#!/bin/sh
# O206's in-process A/B, both sides built as one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1, each side in its
# worktree's target-cgu1): what_a_body_in_partitions_costs (scan_cpu), side A (wt-a, the harness's commit) against side
# B (wt-b, the candidate), four rounds a side in the order A B B A B A A B. Each round runs its side on mimalloc and on
# the system's malloc, the two in turn and their order alternating by round, the data directory wiped before each run.
# The one shard is on cpu 8, the client on 12 to 14. Run it from run-inproc-cgu1.sh, which raises locked memory and holds
# europa's tmdb node; reef.service is never touched. RESUME=1 keeps every round that finished.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o206-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o206/inproc-cgu1}
DATA=/optane/o206
mkdir -p "$OUT"
# each side's test binary, as its build named it
bin_of() {
    echo "$AB/$1/$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-cgu1-$1.log" | tail -1)"
}
for side in wt-a wt-b; do
    [ -x "$(bin_of $side)" ] || { echo "$side's scan_cpu binary is missing: $(bin_of $side)"; exit 1; }
done
n=0
for side in A B B A B A A B; do
    n=$((n + 1))
    wt=wt-a
    [ "$side" = B ] && wt=wt-b
    # the allocators in turn, mimalloc first in odd rounds
    order="mimalloc system"
    [ $((n % 2)) -eq 0 ] && order="system mimalloc"
    for alloc in $order; do
        out="$OUT/r$n-$side-$alloc.txt"
        # a run already taken is kept (RESUME=1)
        if [ "${RESUME:-0}" = 1 ] && grep -q "test result: ok" "$out" 2>/dev/null; then
            echo "round $n side $side $alloc kept"
            continue
        fi
        rm -rf "$DATA"
        mkdir -p "$DATA"
        SHOAL_SCAN_CPU_ALLOCATOR=$alloc SHOAL_O175_DIR=$DATA SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
            "$(bin_of $wt)" --ignored --nocapture --exact what_a_body_in_partitions_costs > "$out" 2>&1
        echo "round $n side $side $alloc exit $?"
    done
done
rm -rf "$DATA"
echo "every round done"
