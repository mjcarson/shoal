#!/bin/sh
# Build each side of O205's A/B in release, one after the other, each in its worktree's own target dir, its log naming
# the test binary inproc.sh runs. Never two builds at once: glommio's build script runs liburing's configure in the
# shared checkout.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o205-ab
for side in wt-before wt-after; do
    (cd "$AB/$side" && cargo test --release -p shoal --test scan_pages --no-run) \
        > "$AB/build-inproc-$side.log" 2>&1
    echo "$side build exit $?"
done
