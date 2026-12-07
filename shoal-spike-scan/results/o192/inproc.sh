#!/bin/sh
# O192's in-process runs on europa: what_a_merge_holds (shoal/tests/merge_holds.rs), one release binary, a cluster of
# one of four shards kept off physical cores 12 to 15 with the client on cpus 12 to 15, as X21's writes leg ran. Each
# run is a fresh node on the Optane, new 1 KiB partitions DEPTHS in flight through a warmup and a window, every merge
# poll timed by its own cpu, one JSON line a run (MERGE_HOLD). SIDES names the sides each round runs, the first
# moving on by one a round: `on` is the tree as built, `held` its merges' steps held (faults::hold_merge_yields),
# `on100` its merge queue at the scan queue's 100 µs goal (faults::set_merge_goal), so every side is one binary.
# The runs of 2026-12-07 were made while the goal was 100 µs, so their `on` is today's `on100` and their `on500`
# today's `on`. Europa's tmdb node, the maintenance timers and the governor are held for the runs and put back on
# every way out; reef.service is never touched.
#
#   QUICK=1 sh inproc.sh          # one round, a 3 s warmup and an 8 s window, to prove every arm runs
#   SIDES=held,on,on100 sh inproc.sh    # side B's A/B: eight rounds of both depths, each side in turn
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o192/inproc}
TARGET=${TARGET:-/optane/shoal-target}
DATA=/optane/o192
SIDES=${SIDES:-on}
DEPTHS=${DEPTHS:-32,256}
ROUNDS=${ROUNDS:-8}
WARMUP=${WARMUP:-10}
SECS=${SECS:-30}
NAME=${NAME:-runs}
if [ "${QUICK:-0}" = 1 ]; then
    ROUNDS=1 WARMUP=3 SECS=8 NAME=quick
fi
mkdir -p "$OUT"
note() {
    echo "$(date -Is) $1" >> "$OUT/summary.txt"
}
was=$(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# the governor, the timers and the node put back as they were found, the scratch directory removed
restore() {
    trap - EXIT INT TERM
    rm -rf "$DATA"
    sudo -n cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    if [ "$node" = active ]; then
        sudo -n systemctl start shoal-tmdb
    fi
    note "restored: governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)"
}
cd "$REPO"
note "$NAME at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto shoal-derive || echo " with changes, diff sha256 $(git diff HEAD -- shoal shoal-core shoal-proto shoal-derive | sha256sum | cut -c1-16)"): sides $SIDES, depths $DEPTHS, $ROUNDS rounds, ${WARMUP}s + ${SECS}s, reef $(systemctl is-active reef)"
# the binary, built before anything is held
CARGO_TARGET_DIR=$TARGET cargo test --release -p shoal --test merge_holds --no-run > "$OUT/build-$NAME.log" 2>&1 || { echo "the build failed"; exit 1; }
BIN=$(sed -n 's/.*Executable tests\/merge_holds.rs (\(.*\))/\1/p' "$OUT/build-$NAME.log" | tail -1)
case "$BIN" in /*) ;; *) BIN=$REPO/$BIN ;; esac
[ -x "$BIN" ] || { echo "no binary in the build's log"; exit 1; }
note "binary $BIN, sha256 $(sha256sum "$BIN" | cut -c1-16)"
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
# no upgrade left running under the runs
while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
    sleep 10
done
sudo -n cpupower frequency-set -g performance > /dev/null
note "held: shoal-tmdb (was $node) and the timers stopped, governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor) (was $was)"
rm -rf "$DATA"; mkdir -p "$DATA"
SHOAL_MERGE_HOLD_DIR=$DATA SHOAL_MERGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 \
    MERGE_HOLD_SIDES=$SIDES MERGE_HOLD_DEPTHS=$DEPTHS MERGE_HOLD_ROUNDS=$ROUNDS MERGE_HOLD_WARMUP=$WARMUP \
    MERGE_HOLD_SECS=$SECS MERGE_HOLD_LABEL=europa \
    "$BIN" --ignored --nocapture --exact what_a_merge_holds > "$OUT/$NAME.txt" 2>&1
status=$?
grep '^MERGE_HOLD ' "$OUT/$NAME.txt" | sed 's/^MERGE_HOLD //' > "$OUT/$NAME.jsonl"
note "$NAME exit $status, $(wc -l < "$OUT/$NAME.jsonl") runs"
