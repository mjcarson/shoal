#!/bin/sh
# Build each side of O205's A/B again at one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1), each into its
# wt-*/target-cgu1, one after the other, its log naming the test binary inproc-cgu1.sh runs: whether the first set's
# archived idle scan, 1.036 times side A's on a path O205 encodes nothing on, is the build's layout
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o205-ab
for side in wt-before wt-after; do
    (cd "$AB/$side" && CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR="$AB/$side/target-cgu1" \
        cargo test --release -p shoal --test scan_pages --no-run) > "$AB/build-inproc-cgu1-$side.log" 2>&1
    echo "$side build exit $?"
done
