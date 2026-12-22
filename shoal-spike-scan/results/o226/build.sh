#!/bin/sh
# O226: build the timing harness at one commit in the bisect worktree, and keep its binary
#
#   sh build.sh <commit> <debug|release>
#   CPU=znver1 sh build.sh <commit> release      # for a Zen1 lab host: its own target dir, binary <commit>-znver1
#
# The worktree ../shoal-o226 sits beside the repo for its path dependencies; its target dir is its own, on the
# Optane. A release build has one codegen unit, as an in-process A/B does. Builds run one at a time.
set -eu
SHA=$(git -C /home/mcarson/projects/claude/shoal rev-parse --short=8 "$1")
PROFILE=$2
WT=/home/mcarson/projects/claude/shoal-o226
BINS=/optane/o226-bins
mkdir -p "$BINS"
cd "$WT"
git checkout -q --detach "$SHA"
cp /home/mcarson/projects/claude/shoal/target/lab/o226/o226_get_timing.rs shoal/tests/o226_get_timing.rs
FLAG=""
if [ "$PROFILE" = release ]; then
    FLAG=--release
fi
TARGET=/optane/o226-target
NAME=$SHA-$PROFILE
if [ -n "${CPU:-}" ]; then
    # a lab host's cpu, never native, which dies of SIGILL there; RUSTFLAGS wins over the workspace's own
    export RUSTFLAGS="-C target-cpu=$CPU"
    TARGET=/optane/o226-target-$CPU
    NAME=$SHA-$CPU
fi
LOG="$BINS/build-$NAME.log"
start=$(date +%s)
CARGO_TARGET_DIR=$TARGET CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    cargo test $FLAG -p shoal --test o226_get_timing --no-run > "$LOG" 2>&1 || { tail -30 "$LOG"; exit 1; }
EXE=$(grep -o "$TARGET/[^)]*/o226_get_timing-[0-9a-f]*" "$LOG" | tail -1)
cp "$EXE" "$BINS/$NAME"
echo "built $NAME in $(( $(date +%s) - start )) s: $BINS/$NAME"
