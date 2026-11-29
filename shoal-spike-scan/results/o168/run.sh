#!/bin/sh
# O168's measurement: scan_edges' `what_a_fragmented_partition_draws`, the most a scan's page of an archived partition with a
# fragment over its base draws from its node's scan budget against its bytes, beside one with no fragment, at 4, 16 and
# 64 MiB, each page's time, and X19's E2 case of 17 MiB under a four-shard node's default budget, in process on europa.
# BEFORE and AFTER are the release test binaries built at 284159ba (its worktree, this file's scan_edges.rs copied in) and on
# O168, each in a target dir it alone was last built into; the sides run ABBA, the shards placed off cores 0-7 and the test's
# own threads on cpus 12-14. START numbers the first round, so a second run of four is kept beside the first
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o168}
BEFORE=${BEFORE:-/optane/o168-bin/before}
AFTER=${AFTER:-/optane/o168-bin/after}
mkdir -p "$OUT" /optane/o168
round=${START:-1}
round=$((round - 1))
for side in before after after before; do
    round=$((round + 1))
    case $side in
        before) bin=$BEFORE ;;
        after) bin=$AFTER ;;
    esac
    env -u SHOAL_CHILD_LOG SHOAL_FRAGMENT_DIR=/optane/o168 taskset -c 12-14 "$bin" --ignored --nocapture --test-threads 1 \
        what_a_fragmented_partition_draws > "$OUT/r$round-$side.txt" 2>&1
    grep -o "O168 {.*" "$OUT/r$round-$side.txt" | sed "s/^O168 /$side /"
done
rm -rf /optane/o168
