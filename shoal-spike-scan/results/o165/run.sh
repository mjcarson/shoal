#!/bin/sh
# O165's timing: page_holds' get arm, before and after, ABBA, in process on europa
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o165}
mkdir -p "$OUT"
bin() { ls -t /optane/o165-target/$1/release/build/shoal/*/out/page_holds-* | grep -v '\.d$' | head -1; }
BEFORE=$(bin before); AFTER=$(bin after)
echo "before $BEFORE"; echo "after $AFTER"
n=0
for side in before after after before; do
  n=$((n+1))
  case $side in before) b=$BEFORE; dir=/home/mcarson/projects/claude/shoal-o165-before/shoal;; after) b=$AFTER; dir=/home/mcarson/projects/claude/shoal/shoal;; esac
  rm -rf /optane/o165; mkdir -p /optane/o165
  echo "== round $n $side $(date -u +%FT%TZ)"
  (cd "$dir" && env -u SHOAL_CHILD_LOG PAGE_HOLD_PATHS=get PAGE_HOLD_SIZES=64 PAGE_HOLD_BOUNDS=1024 PAGE_HOLD_SECS=8 \
     PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o165 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
     MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 "$b" --ignored --nocapture what_a_large_partitions_page_holds_its_shard_for) \
     > "$OUT/r$n-$side.txt" 2>&1
  grep -E "^\| 64 MiB" "$OUT/r$n-$side.txt" || true
done
rm -rf /optane/o165
