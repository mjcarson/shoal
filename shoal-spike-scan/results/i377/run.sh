#!/bin/sh
# Item 377's measurement: scan_edges' `what_a_lone_row_draws`, the most a scan's page of a sorted partition of 4,096
# kibibyte rows draws from its node's scan budget against its bytes, with and without a lone row of 16 MiB among them,
# resident, archived under new rows, the lone row new over the archive, and archived under a fragment, and each page's
# time, in process on europa. BEFORE and AFTER are the release test binaries built at e3d60152 (its worktree, this
# file's scan_edges.rs copied in) and on item 377's fix, each as one codegen unit in a target dir it alone was built
# into; the sides run ABBA, the shards placed off cores 0-7 and the test's own threads on cpus 12-14. START numbers the
# first round, so a second run of four is kept beside the first
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/i377}
BEFORE=${BEFORE:-/optane/i377-bin/before}
AFTER=${AFTER:-/optane/i377-bin/after}
mkdir -p "$OUT" /optane/i377
round=${START:-1}
round=$((round - 1))
for side in before after after before; do
    round=$((round + 1))
    case $side in
        before) bin=$BEFORE ;;
        after) bin=$AFTER ;;
    esac
    env -u SHOAL_CHILD_LOG SHOAL_LONE_DIR=/optane/i377 taskset -c 12-14 "$bin" --ignored --nocapture --test-threads 1 \
        what_a_lone_row_draws > "$OUT/r$round-$side.txt" 2>&1
    grep -o "I377 {.*" "$OUT/r$round-$side.txt" | sed "s/^I377 /$side /"
done
rm -rf /optane/i377
