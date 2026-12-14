#!/bin/sh
# O206's side B (wt-b, the candidate), built as one codegen unit in its worktree's target-cgu1 under target/lab/o206-ab,
# as side A's was (build-a.sh), its log naming the test binary inproc-cgu1.sh runs
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o206-ab
cd "$AB/wt-b" || exit 1
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1 \
    cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-cgu1-wt-b.log" 2>&1
echo "wt-b cgu1 exit $?"
