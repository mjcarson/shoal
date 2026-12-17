#!/bin/sh
# O212's two sides, each its scan_cpu test binary built as one codegen unit (target-cgu1), then with frame pointers and
# line tables for its profile (target-prof-fp), every build one after the other. Side A is wt-a at f44ea802, the commit
# before O212; side B is wt-b at O212's commit. Each worktree sits under target/lab/o212-ab beside the symlinks of
# glommio's, openraft's and base2histogram's forks.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o212-ab
for side in a b; do
    (cd "$AB/wt-$side" && CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1 \
        cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-cgu1-wt-$side.log" 2>&1)
    echo "cgu1 wt-$side exit $?" >> "$AB/builds.done"
done
for side in a b; do
    (cd "$AB/wt-$side" && CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
        RUSTFLAGS="-Ctarget-cpu=native -Cforce-frame-pointers=yes" CARGO_TARGET_DIR=target-prof-fp \
        cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-prof-fp-wt-$side.log" 2>&1)
    echo "prof-fp wt-$side exit $?" >> "$AB/builds.done"
done
echo "every build done" >> "$AB/builds.done"
