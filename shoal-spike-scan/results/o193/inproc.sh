#!/bin/sh
# O193's in-process runs on europa: what_an_index_of_many_commits_costs (shoal/tests/order_runs.rs), one release
# binary, a standalone node of two shards kept off physical cores 12 to 15 with the client on cpus 12 to 14. Each run
# is a fresh node on the Optane whose intent logs rotate at 16 KiB, so a load of four million writes to a declared
# table commits each shard's order index some thousands of times; it loads a shape (`grow`, every write a new day,
# or `bounded`, random days of a fixed set with one write in eight a delete), samples every index's runs while it
# loads, waits for the index to come to rest, restarts the node, and reads the first covering ordered page of each
# of 256 sensors cold, one JSON line a run (ORDER_RUNS). SIDES names the sides each round runs, the first moving on
# by one a round: `tiered` holds the merge rule as it was before O193 (faults::hold_lazy_merges), `lazy` is the tree,
# its oldest run taking in a stretch holding a quarter of it, and `lazy2` the same at a half
# (faults::set_absorb_ratio). Europa's tmdb node, the maintenance timers and the governor are held for the runs and
# put back on every way out; reef.service is never touched.
#
#   QUICK=1 sh inproc.sh                 # one round of a million writes a shape, to prove every arm runs
#   SIDES=tiered,lazy,lazy2 sh inproc.sh  # the A/B: four rounds of both shapes, each side in turn
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o193/inproc}
TARGET=${TARGET:-/optane/shoal-target}
DATA=/optane/o193
SIDES=${SIDES:-tiered,lazy,lazy2}
SHAPES=${SHAPES:-grow,bounded}
ROUNDS=${ROUNDS:-4}
DAYS=${DAYS:-1024}
WRITES=${WRITES:-4194304}
NAME=${NAME:-runs}
if [ "${QUICK:-0}" = 1 ]; then
    ROUNDS=1 DAYS=256 WRITES=1048576 NAME=quick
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
note "$NAME at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto shoal-derive || echo " with changes, diff sha256 $(git diff HEAD -- shoal shoal-core shoal-proto shoal-derive | sha256sum | cut -c1-16)"): sides $SIDES, shapes $SHAPES, $ROUNDS rounds, $DAYS days, $WRITES writes, reef $(systemctl is-active reef)"
# the binary, built before anything is held
CARGO_TARGET_DIR=$TARGET cargo test --release -p shoal --test order_runs --no-run > "$OUT/build-$NAME.log" 2>&1 || { echo "the build failed"; exit 1; }
BIN=$(sed -n 's/.*Executable tests\/order_runs.rs (\(.*\))/\1/p' "$OUT/build-$NAME.log" | tail -1)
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
SHOAL_ORDER_RUNS_DIR=$DATA ORDER_RUNS_SIDES=$SIDES ORDER_RUNS_SHAPES=$SHAPES ORDER_RUNS_ROUNDS=$ROUNDS \
    ORDER_RUNS_DAYS=$DAYS ORDER_RUNS_WRITES=$WRITES ORDER_RUNS_LABEL=europa \
    "$BIN" --ignored --nocapture --exact what_an_index_of_many_commits_costs > "$OUT/$NAME.txt" 2>&1
status=$?
grep '^ORDER_RUNS ' "$OUT/$NAME.txt" | sed 's/^ORDER_RUNS //' > "$OUT/$NAME.jsonl"
note "$NAME exit $status, $(wc -l < "$OUT/$NAME.jsonl") runs"
