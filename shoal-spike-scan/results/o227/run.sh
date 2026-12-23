#!/bin/sh
# O227 and O229's timing: page_holds' insert and overlay arms, three sides, in process on europa. An insert's arm gets one
# archived line of the next 64 MiB partition in pieces, which holds it in place, then inserts one line into it, which
# deserializes it (O227); an overlay's arm is O201's. Both evict a loaded partition each round, which O229 frees a
# piece a poll. Sides: before is 8afc7fd8, o227 is e50e6385, after is 92da16c4, each with the after's harness.
# PROFILE=1 runs one after round under perf on the shard's cpu instead.
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o227}
mkdir -p "$OUT"
# absolute, since each round runs from its side's tree
OUT=$(cd "$OUT" && pwd)
BEFORE=$(cat /optane/o227-target/before.bin); MID=$(cat /optane/o227-target/mid.bin); AFTER=$(cat /optane/o227-target/after.bin)
echo "before $BEFORE"; echo "o227 $MID"; echo "after $AFTER"
# one round of both arms, its log at $2
round() {
  case $1 in
    before) b=$BEFORE; dir=/home/mcarson/projects/claude/shoal-o227-before/shoal;;
    o227) b=$MID; dir=/home/mcarson/projects/claude/shoal-o227-mid/shoal;;
    after) b=$AFTER; dir=/home/mcarson/projects/claude/shoal/shoal;;
  esac
  rm -rf /optane/o227; mkdir -p /optane/o227
  (cd "$dir" && $PERF env -u SHOAL_CHILD_LOG PAGE_HOLD_PATHS=${PATHS:-insert,overlay} PAGE_HOLD_SIZES=64 PAGE_HOLD_BOUNDS=1024 \
     PAGE_HOLD_SECS=8 PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o227 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
     MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 "$b" --ignored --nocapture what_a_large_partitions_page_holds_its_shard_for) \
     > "$2" 2>&1
  grep -E "^\| [0-9]+ MiB|gets that merged|inserts that deserialized|budget evicted" "$2" || true
}
if [ -n "${PROFILE:-}" ]; then
  # the shard's cpu sampled on CLOCK_MONOTONIC, the clock the run's slow gets are stamped on
  PERF="sudo -n perf record -e cycles:u -F 4000 -k mono -C 8 -o $OUT/profile-after.data -- sudo -n -u mcarson"
  echo "== profiled after round $(date -u +%FT%TZ)"
  round after "$OUT/profile-run.txt"
  sudo -n chown mcarson:mcarson "$OUT/profile-after.data"
else
  PERF=
  n=0
  for side in ${SIDES:-before o227 after after o227 before}; do
    n=$((n+1))
    echo "== round $n $side $(date -u +%FT%TZ)"
    round $side "$OUT/r$n-$side.txt"
  done
fi
rm -rf /optane/o227
