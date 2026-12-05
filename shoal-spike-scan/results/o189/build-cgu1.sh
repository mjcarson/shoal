#!/bin/sh
# O189's sides B and C, each built as one codegen unit in its own worktree's target-cgu1, one after the other (side A's
# was built by its profile's build). B is the commit named by B_AT, C by C_AT; each worktree sits under
# target/lab/o189-ab beside the symlinks of glommio's, openraft's and base2histogram's forks.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o189-ab
for side in b c; do
    (cd "$AB/wt-$side" && CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1 \
        cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-cgu1-wt-$side.log" 2>&1)
    echo "wt-$side exit $?" >> "$AB/builds-bc.done"
done
