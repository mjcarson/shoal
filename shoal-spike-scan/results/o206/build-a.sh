#!/bin/sh
# O206's side A (wt-a, the harness's commit), built twice in its worktree under target/lab/o206-ab, beside the symlinks
# of glommio's, openraft's and base2histogram's forks, one build after the other, never at once:
# - as the A/B builds it, one codegen unit (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1, target-cgu1), for today's gap;
# - the same with line tables and frame pointers, Rust's and mimalloc's C (target-prof-fp), for the profile: DWARF
#   unwinding leaves most of a shard's async polls with no frame (O188), and RUSTFLAGS replaces .cargo/config.toml's
#   native target, so it is named again.
# Each build's log names the test binary the runs and the profile take.
set -u
AB=/home/mcarson/projects/claude/shoal/target/lab/o206-ab
cd "$AB/wt-a" || exit 1
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_TARGET_DIR=target-cgu1 \
    cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-cgu1-wt-a.log" 2>&1
echo "wt-a cgu1 exit $?"
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
    RUSTFLAGS="-Ctarget-cpu=native -Cforce-frame-pointers=yes" CFLAGS=-fno-omit-frame-pointer CARGO_TARGET_DIR=target-prof-fp \
    cargo test --release -p shoal --test scan_cpu --no-run > "$AB/build-prof-fp-wt-a.log" 2>&1
echo "wt-a prof-fp exit $?"
