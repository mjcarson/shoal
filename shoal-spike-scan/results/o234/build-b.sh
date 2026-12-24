#!/bin/sh
# O234's side B (wt-b, the candidate), built as one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1) in its
# worktree under target/lab/o234-ab, beside the symlinks of glommio's, openraft's, base2histogram's and libmimalloc-sys's
# forks, into a target directory of its own on the Optane. Build the two sides one after the other, never at once. The
# log names the test binary inproc.sh runs.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o234-ab
cd "$AB/wt-b" || exit 1
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=/optane/shoal-target/o234-ab/target-b \
    cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-cgu1-wt-b.log" 2>&1
echo "wt-b cgu1 exit $?"
