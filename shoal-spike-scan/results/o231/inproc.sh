#!/bin/sh
# O231's in-process A/B on europa: what_a_count_of_small_partitions_costs printing every run (1c4bbea0), the commit
# before O204 with that harness cherry-picked (A, wt-before, 032831ad, never merged) against O231's harness at the tip
# (B, wt-head, 1c4bbea0), and O231's fix (C, wt-fix, 9f83a701) where ORDER names it, in the order ORDER (A B B A B A
# A B B A A B unless named; ABC=1 names twelve rounds a side, each side in each place of a three as often), each round
# a process of RUNS runs a way (three unless named), on the allocator ALLOC names:
#   system    the system's malloc, as O204 measured, so the criterion's set
#   mimalloc  a deployed node's, at a node's setting: its purge MIMALLOC_PURGE_DELAY ms after a free (100), its
#             collection every MIMALLOC_GENERIC_COLLECT slow allocations (1,000,000) and its purge budget
#             MIMALLOC_PURGE_BUDGET µs (50), which side A's stock mimalloc does not have and ignores
# The data directory is wiped before each round, two shards on cpus 8 and 9 and the client on 12 to 14. Each round's
# file ends with /proc/vmstat's compaction and huge-page fault counters before and after it and the host's buddyinfo
# before it, so a huge-page fault's compaction (O218) shows. Europa's tmdb node is held by run-inproc.sh, and
# reef.service is never touched. Run from a shell whose locked memory is unlimited (run-inproc.sh).
#
#   ALLOC=system sh inproc.sh                         # the criterion's set
#   ALLOC=mimalloc sh inproc.sh                       # a node's allocator
#   QUICK=1 ALLOC=system sh inproc.sh                 # each side once
#   RUNS=10 NAME=runs10 ALLOC=system sh inproc.sh     # ten runs a way
#   ABC=1 ALLOC=system sh inproc.sh                   # A, B and the fix, C, twelve rounds a side
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o231-ab
ALLOC=${ALLOC:-system}
RUNS=${RUNS:-3}
NAME=${NAME:-inproc}
ORDER=${ORDER:-A B B A B A A B B A A B}
# A, B and C, each side first, second and third of a three four times and after each other side as often
if [ "${ABC:-0}" = 1 ]; then
    ORDER="A B C B C A C A B A C B B A C C B A A B C B C A C A B A C B B A C C B A"
    NAME=${NAME_ABC:-abc}
fi
if [ "${QUICK:-0}" = 1 ]; then
    ORDER="A B"
    NAME=quick
fi
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o231/$NAME-$ALLOC}
DATA=/optane/o231
# each side's test binary, as its build named it
bin_of() {
    sed -n 's/.*Executable tests\/scan_aggregates.rs (\(.*\))/\1/p' "$AB/build-$1.log" | tail -1
}
A="$AB/wt-before/$(bin_of A)"
B="$AB/wt-head/$(bin_of B)"
[ -x "$A" ] && [ -x "$B" ] || { echo "a side's binary is missing: $A $B"; exit 1; }
# side C only where the order names it
C=""
case " $ORDER " in
*" C "*)
    C="$AB/wt-fix/$(bin_of C)"
    [ -x "$C" ] || { echo "side C's binary is missing: $C"; exit 1; }
    ;;
esac
# the allocator and, for mimalloc, a node's setting of it
case "$ALLOC" in
system) MI="" ;;
mimalloc) MI="MIMALLOC_PURGE_DELAY=100 MIMALLOC_GENERIC_COLLECT=1000000 MIMALLOC_PURGE_BUDGET=50" ;;
*) echo "ALLOC is system or mimalloc"; exit 1 ;;
esac
mkdir -p "$OUT"
# the counters a huge-page fault's compaction moves (O218)
vm() {
    grep -E '^(compact_stall|compact_fail|compact_success|thp_fault_alloc|thp_fault_fallback) ' /proc/vmstat | tr '\n' ' '
}
n=0
for side in $ORDER; do
    n=$((n + 1))
    bin=$A
    [ "$side" = B ] && bin=$B
    [ "$side" = C ] && bin=$C
    rm -rf "$DATA"
    mkdir -p "$DATA"
    f="$OUT/r$n-$side.txt"
    before=$(vm)
    buddy=$(grep Normal /proc/buddyinfo)
    # $MI is split into its assignments on purpose
    # shellcheck disable=SC2086
    env $MI SHOAL_AGGREGATE_ALLOCATOR="$ALLOC" SHOAL_AGGREGATE_RUNS="$RUNS" \
        SHOAL_AGGREGATE_DIR=$DATA SHOAL_AGGREGATE_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 "$bin" \
        --ignored --nocapture --exact what_a_count_of_small_partitions_costs > "$f" 2>&1
    code=$?
    {
        echo
        echo "vmstat before: $before"
        echo "vmstat after: $(vm)"
        echo "buddyinfo before: $buddy"
        echo "exit: $code"
    } >> "$f"
    echo "round $n side $side exit $code"
done
rm -rf "$DATA"
echo "every round done"
