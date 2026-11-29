#!/bin/sh
# O167's timing: page_holds' merge arm, a cluster of one's merges of one-line updates to a 64 MiB partition in pieces
# beside a resident get on the same shard, rewritten whole as before O167 and in pieces, ABBA, in one process on
# europa. Both sides are one build: faults::rewrite_pieces_whole forces the whole path for an arm
set -eu
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o167}
mkdir -p "$OUT" /optane/o167
env -u SHOAL_CHILD_LOG PAGE_HOLD_PATHS=merge PAGE_HOLD_SIZES=64 PAGE_HOLD_BOUNDS=1024 PAGE_HOLD_SECS=8 \
    PAGE_HOLD_MERGE_SIDES=whole,pieces,pieces,whole PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7 SHOAL_PAGE_HOLD_DIR=/optane/o167 \
    SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 \
    taskset -c 9-14 cargo test --release -p shoal --test page_holds -- --ignored --nocapture > "$OUT/run.txt" 2>&1
grep -E "^\| [0-9]+ MiB" "$OUT/run.txt" || true
rm -rf /optane/o167
