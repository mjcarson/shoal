#!/bin/bash
# The lab's programs, for the oldest cpu among its hosts: the node and side B's loader at a commit, and side A's loader, which imports as
# every commit before 5fe4f43b did: that commit with side-a.patch on it, which keeps 32 bundles of 100 rows in flight whatever a node
# says, sends a row again after its pause alone, and still counts what is shed.
#
# One build after the other, each into a target dir of its own: in a shared one cargo takes the second side's crates as fresh.
#
# Usage: [SIDES="B A"] build.sh <commit>
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
L=$REPO/target/lab/import-pace
mkdir -p "$L/bin"
export RUSTFLAGS="-C target-cpu=znver1" CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=4
for side in ${SIDES:-B A}; do
    free=$(df --output=avail -BG / | tail -1 | tr -dc 0-9)
    [ "$free" -ge 5 ] || { echo "stopped before $side: $free GB free"; exit 1; }
    # beside the repository, for the sibling path dependencies
    tree=$REPO/../shoal-import-$side
    at=$1; [ "$side" = B ] || at=5fe4f43b
    git -C "$REPO" worktree add --detach "$tree" "$at"
    [ "$side" = B ] || git -C "$tree" apply "$HERE/side-a.patch"
    export CARGO_TARGET_DIR=$L/target-$side
    (cd "$tree" && cargo build --release -p tmdb-dataset > "$L/build-$side.log" 2>&1) || { tail -30 "$L/build-$side.log"; exit 1; }
    cp "$CARGO_TARGET_DIR/release/tmdb-dataset-loader" "$L/bin/loader-$side"
    [ "$side" = A ] || cp "$CARGO_TARGET_DIR/release/tmdb-dataset-node" "$L/bin/node"
    rm -rf "$CARGO_TARGET_DIR"
    git -C "$REPO" worktree remove --force "$tree"
    echo "side $side built, $free GB were free"
done
cmp -s "$L/bin/loader-A" "$L/bin/loader-B" && { echo "the two sides are one program"; exit 1; }
(cd "$L/bin" && sha256sum loader-A loader-B node | tee sha256.txt)
