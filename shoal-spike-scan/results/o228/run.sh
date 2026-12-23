#!/bin/sh
# O228's timing: page_holds' chain arm, two sides, in process on europa. Four 64 MiB partitions in records of at most
# 1 MiB, each with one line merged as a fragment over its pieces before the run, got in turn on a shard whose rows hold
# one, so every get reads its pieces and the fragment over them. Sides: before is 40fc17f6 with the after's harness
# copied in (../shoal-o228-before, with fold_chain's stretch hook, which no timing arms), after is edd38261, each built
# into its own target dir on the Optane with one codegen unit. PROFILE=1 runs one after round under perf on the shard's
# cpu instead.
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o228}
mkdir -p "$OUT"
# absolute, since each round runs from its side's tree
OUT=$(cd "$OUT" && pwd)
BEFORE=$(cat /optane/o228-target/before.bin); AFTER=$(cat /optane/o228-target/after.bin)
echo "before $BEFORE"; echo "after $AFTER"
# one round of the arm, its log at $2
round() {
  case $1 in
    before) b=$BEFORE; dir=/home/mcarson/projects/claude/shoal-o228-before/shoal;;
    after) b=$AFTER; dir=/home/mcarson/projects/claude/shoal/shoal;;
  esac
  rm -rf /optane/o228; mkdir -p /optane/o228
  (cd "$dir" && $PERF env -u SHOAL_CHILD_LOG PAGE_HOLD_PATHS=${PATHS:-chain} PAGE_HOLD_SIZES=64 PAGE_HOLD_BOUNDS=1024 \
     PAGE_HOLD_SECS=8 PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o228 SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc \
     MIMALLOC_PURGE_DELAY=100 taskset -c 9-14 "$b" --ignored --nocapture what_a_large_partitions_page_holds_its_shard_for) \
     > "$2" 2>&1
  grep -E "^\| [0-9]+ MiB|gets that read|under a fragment after|budget evicted" "$2" || true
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
  for side in ${SIDES:-before after after before}; do
    n=$((n+1))
    echo "== round $n $side $(date -u +%FT%TZ)"
    round $side "$OUT/r$n-$side.txt"
  done
fi
rm -rf /optane/o228
