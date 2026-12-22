#!/bin/sh
# O226: build the timing harness at one commit in the bisect worktree, and keep its binary
#
#   sh build.sh <commit> <debug|release>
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
LOG="$BINS/build-$SHA-$PROFILE.log"
start=$(date +%s)
CARGO_TARGET_DIR=/optane/o226-target CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    cargo test $FLAG -p shoal --test o226_get_timing --no-run > "$LOG" 2>&1 || { tail -30 "$LOG"; exit 1; }
EXE=$(grep -o '/optane/o226-target/[^)]*/o226_get_timing-[0-9a-f]*' "$LOG" | tail -1)
cp "$EXE" "$BINS/$SHA-$PROFILE"
echo "built $SHA $PROFILE in $(( $(date +%s) - start )) s: $BINS/$SHA-$PROFILE"
