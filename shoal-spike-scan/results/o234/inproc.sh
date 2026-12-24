#!/bin/sh
# O234's in-process A/B, both sides built as one codegen unit (build-a.sh, build-b.sh, into the Optane's target dirs):
# what_a_title_lookup_costs, then what_a_spec_costs (scan_cpu), side A (wt-a, the harness's commit) against side B (wt-b,
# the candidate), four rounds a side in the order A B B A B A A B, each on mimalloc, the node's allocator, the data
# directory wiped before each run. The one shard is on cpu 8, the client on 12 to 14. Run it from run-inproc.sh, which
# raises locked memory and holds europa's tmdb node; reef.service is never touched. RESUME=1 keeps every round that
# finished.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o234-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o234/inproc-cgu1}
DATA=/optane/o234
mkdir -p "$OUT"
# each side's test binary, as its build named it: a target directory outside the worktree is named whole
bin_of() {
    sed -n 's/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p' "$AB/build-cgu1-$1.log" | tail -1
}
for side in wt-a wt-b; do
    [ -x "$(bin_of $side)" ] || { echo "$side's scan_cpu binary is missing: $(bin_of $side)"; exit 1; }
done
n=0
for side in A B B A B A A B; do
    n=$((n + 1))
    wt=wt-a
    [ "$side" = B ] && wt=wt-b
    titles="$OUT/r$n-$side-titles.txt"
    spec="$OUT/r$n-$side-spec.txt"
    # a round already taken is kept (RESUME=1)
    if [ "${RESUME:-0}" = 1 ] && grep -q "test result: ok" "$titles" 2>/dev/null \
        && grep -q "test result: ok" "$spec" 2>/dev/null; then
        echo "round $n side $side kept"
        continue
    fi
    # the filters of titles alone, looked up and searched, on a node of their own
    rm -rf "$DATA"
    mkdir -p "$DATA"
    SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O234_DIR=$DATA SHOAL_O234_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$(bin_of $wt)" --ignored --nocapture --exact what_a_title_lookup_costs > "$titles" 2>&1
    echo "round $n side $side titles exit $?"
    # then O176's and O207's ways, on another
    rm -rf "$DATA"
    mkdir -p "$DATA"
    SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O176_DIR=$DATA SHOAL_O176_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$(bin_of $wt)" --ignored --nocapture --exact what_a_spec_costs > "$spec" 2>&1
    echo "round $n side $side spec exit $?"
done
rm -rf "$DATA"
echo "every round done"
