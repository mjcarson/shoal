#!/bin/sh
# O232's side A (wt-a, the harness's commit), built as one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1) in its
# worktree under target/lab/o232-ab, beside the symlinks of glommio's, openraft's, base2histogram's and libmimalloc-sys's
# forks, into a target directory of its own on the Optane (/ was at 85%). Build one side after the other, never at once.
# The log names the test binary inproc.sh runs.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o232-ab
cd "$AB/wt-a" || exit 1
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=/optane/shoal-target/o232-ab/target-a \
    cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-A.log" 2>&1
echo "wt-a exit $?"
