#!/bin/sh
# O233's side A (wt-a, the harness's commit), built as one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1) in its
# worktree's target-cgu1 under target/lab/o233-ab, beside the symlinks of glommio's, openraft's, base2histogram's and
# libmimalloc-sys's forks. Build the two sides one after the other, never at once. The log names the test binary
# inproc.sh runs.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o233-ab
cd "$AB/wt-a" || exit 1
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1 \
    cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-cgu1-wt-a.log" 2>&1
echo "wt-a cgu1 exit $?"
