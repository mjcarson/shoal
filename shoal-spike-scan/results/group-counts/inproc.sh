#!/bin/sh
# What a count by group costs, on a lab host: two in-process A/Bs, each side a release test binary built with znver1 at one
# codegen unit. Run as the lab's user in a unit of its own by lab.sh, which holds the tmdb node and the governor.
#
#   f175: what_an_aggregate_costs_beside_a_scan_of_rows (scan_aggregates), 2dabdb1d (A) against f0f6f190 (B)
#   f178: what_a_count_by_group_costs (scan_groups), d416b23d (A) against 2a21af9d (B), the harness patched onto both
#
# Two shards on cpus 2 and 4 (cores 0 and 3 kept off) and the client on 6 and 7. The data directory is wiped before each run.
#
# Usage: inproc.sh <out> <pairs> <sides>, such as: inproc.sh runs "f175 f178" "A B B A A B B A A B B A"
set -u
BIN=/var/tmp/group-counts/bin
DATA=/opt/shoal/group-counts
OUT=/var/tmp/group-counts/$1
PAIRS=$2
SIDES=$3
mkdir -p "$OUT"
failed=0
for pair in $PAIRS; do
    # each pair's timing
    test=what_an_aggregate_costs_beside_a_scan_of_rows
    [ "$pair" = f178 ] && test=what_a_count_by_group_costs
    n=0
    for side in $SIDES; do
        n=$((n + 1))
        # only the after side of F178 can group by two fields: the before one would answer the last alone
        unset SHOAL_GROUPS_SEVERAL
        [ "$pair$side" = f178B ] && export SHOAL_GROUPS_SEVERAL=1
        rm -rf "$DATA"
        mkdir -p "$DATA"
        mkdir -p "$OUT/$pair"
        SHOAL_AGGREGATE_DIR=$DATA SHOAL_AGGREGATE_EXCLUDE_CORES=0,3 taskset -c 6,7 "$BIN/$pair-$side" \
            --ignored --nocapture --exact "$test" > "$OUT/$pair/r$(printf %02d $n)-$side.txt" 2>&1
        code=$?
        [ $code = 0 ] || failed=1
        echo "$(date -u +%FT%TZ) $pair round $n side $side exit $code"
    done
done
rm -rf "$DATA"
echo "every round done, failed=$failed"
exit $failed
