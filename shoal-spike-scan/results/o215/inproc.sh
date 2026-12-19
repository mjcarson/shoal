#!/bin/sh
# O215's in-process runs on europa, O192's harness again: what_a_merge_holds (shoal/tests/merge_holds.rs), one release binary, a
# cluster of one of four shards kept off physical cores 12 to 15 with the client on cpus 12 to 15, as X21's writes leg ran.
# Each run is a fresh node on the Optane, new 1 KiB partitions DEPTHS in flight through a warmup and a window, every merge
# poll timed by its own cpu and by its longest item, one JSON line a run (MERGE_HOLD), every poll past 1 ms of its own
# cpu kept whole on it (long_polls_each). SIDES names the sides each round runs, the first moving on by one a round:
# `on` is the tree as built, `held` its merges' steps held as before O192 (faults::hold_merge_yields), both one binary.
#
# At a node's allocator setting unless told: mimalloc collects a shard's heap every MIMALLOC_GENERIC_COLLECT slow
# allocations, 1,000,000 unless set (O194), purges MIMALLOC_PURGE_DELAY ms after a free, 100 unless set (item 353), and
# spends its purges from a budget of MIMALLOC_PURGE_BUDGET µs of a thread's time, 50 unless set (O219), as every unit
# shoaladm renders since 2026-12-19.
#
# With TRACE=1 the binary starts stopped, shoal-spike-scan/results/o215-polls.bt is put on the shards' cpus (every cpu
# but the client's 12 to 15 and their siblings 28 to 31) before it runs a line of its own, and it goes on: a line for
# each poll past 1 ms of wall with what the kernel did inside it, which trace-report.py joins to long_polls_each by
# thread and end. bpftrace itself runs on cpus 11 and 27 and is stopped by its own pid as the binary ends.
#
# Europa's tmdb node, the maintenance timers and the governor are held for the runs and put back on every way out;
# reef.service is never touched.
#
#   QUICK=1 SIDES=on,held sh inproc.sh                           # one round, a 3 s warmup and an 8 s window
#   SIDES=on,held DEPTHS=32,256 ROUNDS=8 NAME=ab sh inproc.sh    # the A/B
#   TRACE=1 SIDES=on DEPTHS=256 ROUNDS=8 NAME=traced sh inproc.sh  # the attribution
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o215/inproc}
TARGET=${TARGET:-/optane/shoal-target}
DATA=/optane/o215
SIDES=${SIDES:-on,held}
DEPTHS=${DEPTHS:-32,256}
ROUNDS=${ROUNDS:-8}
WARMUP=${WARMUP:-10}
SECS=${SECS:-30}
NAME=${NAME:-runs}
TRACE=${TRACE:-0}
if [ "${QUICK:-0}" = 1 ]; then
    ROUNDS=1 WARMUP=3 SECS=8 NAME=quick${NAME_SUFFIX:-}
fi
# the shards' cpus, every cpu but the client's 12 to 15 and their siblings 28 to 31, and the tracer's own
MASK=268374015
TRACE_CPUS=11,27
mkdir -p "$OUT"
note() {
    echo "$(date -Is) $1" >> "$OUT/summary.txt"
}
was=$(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
tracer=
# the tracer stopped by its own pid, the governor, the timers and the node put back as they were found, the scratch
# directory removed
restore() {
    trap - EXIT INT TERM
    if [ -n "$tracer" ]; then
        sudo -n kill -INT "$tracer" 2> /dev/null
    fi
    rm -rf "$DATA"
    sudo -n cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    if [ "$node" = active ]; then
        sudo -n systemctl start shoal-tmdb
    fi
    note "restored: governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)"
}
cd "$REPO"
note "$NAME at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto shoal-derive || echo " with changes, diff sha256 $(git diff HEAD -- shoal shoal-core shoal-proto shoal-derive | sha256sum | cut -c1-16)"): sides $SIDES, depths $DEPTHS, $ROUNDS rounds, ${WARMUP}s + ${SECS}s, trace $TRACE, mimalloc's collection every ${MIMALLOC_GENERIC_COLLECT:-1000000} slow allocations and its purge ${MIMALLOC_PURGE_DELAY:-100} ms after a free from a budget of ${MIMALLOC_PURGE_BUDGET:-50} µs, swap used $(free -m | awk '/^Swap/ { print $3 }') MiB, reef $(systemctl is-active reef)"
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
# the run, started stopped where it is traced, so its pid is known and traced before it runs a line of its own
sh -c 'if [ "$0" = 1 ]; then kill -STOP $$; fi; shift; exec "$@"' "$TRACE" _ env \
    SHOAL_MERGE_HOLD_DIR=$DATA SHOAL_MERGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=${MIMALLOC_PURGE_DELAY:-100} \
    MIMALLOC_GENERIC_COLLECT=${MIMALLOC_GENERIC_COLLECT:-1000000} MIMALLOC_PURGE_BUDGET=${MIMALLOC_PURGE_BUDGET:-50} \
    MERGE_HOLD_SIDES=$SIDES MERGE_HOLD_DEPTHS=$DEPTHS MERGE_HOLD_ROUNDS=$ROUNDS MERGE_HOLD_WARMUP=$WARMUP \
    MERGE_HOLD_SECS=$SECS MERGE_HOLD_LABEL=europa \
    "$BIN" --ignored --nocapture --exact what_a_merge_holds > "$OUT/$NAME.txt" 2>&1 &
pid=$!
if [ "$TRACE" = 1 ]; then
    # the tracer's seconds: every run's start, warmup and window with room over; it is stopped as the binary ends
    sides=$(echo "$SIDES" | tr ',' ' ' | wc -w)
    depths=$(echo "$DEPTHS" | tr ',' ' ' | wc -w)
    trace_secs=$((ROUNDS * sides * depths * (WARMUP + SECS + 20) + 120))
    sleep 0.2
    sudo -n BPFTRACE_PERF_RB_PAGES=1024 taskset -c "$TRACE_CPUS" bpftrace -q -o "$OUT/$NAME.trace" \
        "$REPO/shoal-spike-scan/results/o215-polls.bt" "$pid" "$MASK" "$trace_secs" "$BIN" > "$OUT/$NAME.bterr" 2>&1 &
    tracer=$!
    # the tracer attached once it has printed its first second, at most 60 s
    waited=0
    while [ ! -s "$OUT/$NAME.trace" ] && [ "$waited" -lt 600 ]; do
        sleep 0.1
        waited=$((waited + 1))
    done
    [ -s "$OUT/$NAME.trace" ] || note "$NAME: the tracer printed nothing in 60 s"
    note "$NAME: traced by o215-polls.bt for at most $trace_secs s, attached after $((waited / 10)) s"
    kill -CONT "$pid"
fi
wait "$pid"
status=$?
if [ -n "$tracer" ]; then
    sudo -n kill -INT "$tracer" 2> /dev/null
    wait "$tracer"
    tracer=
    note "$NAME: $(grep -c '^P ' "$OUT/$NAME.trace") polls past 1 ms of wall traced"
fi
grep '^MERGE_HOLD ' "$OUT/$NAME.txt" | sed 's/^MERGE_HOLD //' > "$OUT/$NAME.jsonl"
note "$NAME exit $status, $(wc -l < "$OUT/$NAME.jsonl") runs"
