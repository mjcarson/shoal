#!/bin/sh
# O201's timing: page_holds' overlay arm, before and after, ABBA, in process on europa. Each get of a 64 MiB partition
# in pieces follows a line written over its archive unread, so it merges every piece under that line
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o201}
mkdir -p "$OUT"
bin() { ls -t /optane/o201-target/$1/release/build/shoal/*/out/page_holds-* | grep -v '\.d$' | head -1; }
BEFORE=$(bin before); AFTER=$(bin after)
echo "before $BEFORE"; echo "after $AFTER"
n=0
for side in before after after before; do
  n=$((n+1))
  case $side in before) b=$BEFORE; dir=/home/mcarson/projects/claude/shoal-o201-before/shoal;; after) b=$AFTER; dir=/home/mcarson/projects/claude/shoal/shoal;; esac
  rm -rf /optane/o201; mkdir -p /optane/o201
  echo "== round $n $side $(date -u +%FT%TZ)"
  (cd "$dir" && env -u SHOAL_CHILD_LOG PAGE_HOLD_PATHS=overlay PAGE_HOLD_SIZES=${SIZES:-64} PAGE_HOLD_BOUNDS=1024 PAGE_HOLD_SECS=8 \
     PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o201 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
     MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 "$b" --ignored --nocapture what_a_large_partitions_page_holds_its_shard_for) \
     > "$OUT/r$n-$side.txt" 2>&1
  grep -E "^\| [0-9]+ MiB|gets that merged|budget evicted" "$OUT/r$n-$side.txt" || true
done
rm -rf /optane/o201
