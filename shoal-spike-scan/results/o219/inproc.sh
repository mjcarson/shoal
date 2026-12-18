#!/bin/sh
# O219's in-process A/B on europa: what_a_merge_holds (shoal/tests/merge_holds.rs), O195's harness, each side a
# setting of the libmimalloc-sys fork's purge budget beside mimalloc's own purge at 100 ms. A cluster of one of four
# shards kept off physical cores 12 to 15 with the client on cpus 12 to 15, new 1 KiB partitions DEPTH in flight
# through a warmup and a window. mimalloc reads its options at its start, so every run is a process of its own,
# started stopped so that bpftrace's o195-bursts.bt is on its threads before it runs: every burst of returns
# (MADV_DONTNEED, MADV_FREE and munmap back to back, each begun within GAP_US of the last one's end) of the node's on
# the cpus no client runs on, each past 50 µs with its span, its calls, its bytes and its cpu, every other madvise
# past 50 µs, and a line a second of their counts, the bytes returned, the TLB shootdowns and the faults. The run's
# line carries its window on the monotonic clock, which inproc-report.py cuts the trace to. Europa's tmdb node, the
# maintenance timers and the governor are held for the runs and put back on every way out; reef.service is never
# touched.
#
#   QUICK=1 sh inproc.sh          # one round, a 3 s warmup and an 8 s window, to prove every side runs
#   sh inproc.sh                  # four rounds of every side, the order moving on by one a round
#   MERGE_HOLD_NODE_MEMORY=4GiB NAME=pressed SIDES=d100,b50 sh inproc.sh
#                                 # at a node memory under the run's peak, where the node evicts (O195's pressed/)
#   ALT_BIN=<merge_holds binary> NAME=prices SIDES=d100,b50,xb50 sh inproc.sh
#                                 # beside the tree's build, another (the fork at another commit, built and copied
#                                 # aside), run by every side named with an x before it
#
# The sides (every one at MIMALLOC_GENERIC_COLLECT=1000000, as deployed since O194, MIMALLOC_PURGE_DELAY=100, every
# deployed node's since item 353, and MIMALLOC_VERBOSE=1, so its output holds the options mimalloc took):
#   d100        the fork with no budget: mimalloc's own purge, as every node runs it
#   b<N>        a thread's purge spends from a budget of N µs, renewed at 25% of its time
#   b<N>s<P>    the same, renewed at P% of its time
#   off         PURGE_DELAY=-1, nothing returned: the floor, which a deployed node may not run (Resolved #149)
#   x<side>     <side>'s settings, run by ALT_BIN rather than the tree's build
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
FORK=/home/mcarson/projects/claude/libmimalloc-sys
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o219/inproc}
TARGET=${TARGET:-/optane/shoal-target}
DATA=/optane/o219
SIDES=$(echo "${SIDES:-d100,b50,b25}" | tr ',' ' ')
DEPTH=${DEPTH:-256}
ROUNDS=${ROUNDS:-4}
WARMUP=${WARMUP:-10}
SECS=${SECS:-30}
REST=${REST:-20}
NAME=${NAME:-runs}
# the gap past which a thread's next return begins a burst of its own, µs, as O195 counted them
GAP_US=${GAP_US:-20}
# the trace each run takes, its arguments the run's pid, the cpus, its seconds, the gap and the run's program
TRACE=${TRACE:-shoal-spike-scan/results/o195-bursts.bt}
# every cpu but the client's (12 to 15) and their siblings (28 to 31): the node's shards, its control core and the
# io-wq workers beside them; bpftrace itself runs on 11 and 27 and is no thread of the node's
MASK=268374015
TRACE_CPUS=11,27
if [ "${QUICK:-0}" = 1 ]; then
    ROUNDS=1 WARMUP=3 SECS=8 REST=2 NAME=quick
fi
RUNS=$OUT/$NAME
mkdir -p "$RUNS"
note() {
    echo "$(date -Is) $1" >> "$OUT/summary.txt"
}
# the settings of a side, as the environment's assignments
side_env() {
    case "$1" in
        d100) echo "MIMALLOC_PURGE_DELAY=100" ;;
        off) echo "MIMALLOC_PURGE_DELAY=-1" ;;
        b*s*)
            budget=${1#b}
            case "$budget" in *[!0-9s]*|s*|*s) echo "unknown side $1" >&2; exit 1 ;; esac
            echo "MIMALLOC_PURGE_DELAY=100 MIMALLOC_PURGE_BUDGET=${budget%%s*} MIMALLOC_PURGE_BUDGET_SHARE=${budget#*s}" ;;
        b*)
            case "${1#b}" in ''|*[!0-9]*) echo "unknown side $1" >&2; exit 1 ;; esac
            echo "MIMALLOC_PURGE_DELAY=100 MIMALLOC_PURGE_BUDGET=${1#b}" ;;
        x*) side_env "${1#x}" ;;
        *) echo "unknown side $1" >&2; exit 1 ;;
    esac
}
for side in $SIDES; do
    side_env "$side" > /dev/null || exit 1
    # a side of the other build needs that build
    case "$side" in x*) [ -x "${ALT_BIN:-}" ] || { echo "side $side needs ALT_BIN, an executable"; exit 1; } ;; esac
done
was=$(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# the governor, the timers and the node put back as they were found, any tracer stopped, the scratch directory removed
restore() {
    trap - EXIT INT TERM
    sudo -n pkill -INT -x bpftrace 2> /dev/null
    rm -rf "$DATA"
    sudo -n cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    if [ "$node" = active ]; then
        sudo -n systemctl start shoal-tmdb
    fi
    note "restored: governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)"
}
cd "$REPO"
note "$NAME at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto shoal-derive Cargo.toml Cargo.lock || echo " with changes, diff sha256 $(git diff HEAD -- shoal shoal-core shoal-proto shoal-derive Cargo.toml Cargo.lock | sha256sum | cut -c1-16)"), fork $(git -C "$FORK" rev-parse --short HEAD)$(git -C "$FORK" diff --quiet HEAD || echo " with changes"): sides $SIDES, depth $DEPTH, $ROUNDS rounds, ${WARMUP}s + ${SECS}s, rest ${REST}s, gap ${GAP_US} µs, node memory ${MERGE_HOLD_NODE_MEMORY:-none}, trace $TRACE, reef $(systemctl is-active reef)"
# the binary, built before anything is held and copied aside: mimalloc v2 from the fork, every side one build
mkdir -p "$OUT/bin"
CARGO_TARGET_DIR=$TARGET cargo test --release -p shoal --test merge_holds --no-run > "$OUT/build-$NAME.log" 2>&1 \
    || { echo "the build failed"; exit 1; }
BIN=$(sed -n 's/.*Executable tests\/merge_holds.rs (\(.*\))/\1/p' "$OUT/build-$NAME.log" | tail -1)
case "$BIN" in /*) ;; *) BIN=$REPO/$BIN ;; esac
[ -x "$BIN" ] || { echo "no binary in the build's log"; exit 1; }
RUN_BIN=$OUT/bin/merge_holds-$NAME
cp "$BIN" "$RUN_BIN"
note "binary $BIN, sha256 $(sha256sum "$RUN_BIN" | cut -c1-16)"
# the other build, copied aside too, for the sides named with an x
ALT_RUN_BIN=
if [ -n "${ALT_BIN:-}" ]; then
    ALT_RUN_BIN=$OUT/bin/merge_holds-$NAME-alt
    cp "$ALT_BIN" "$ALT_RUN_BIN"
    note "other build $ALT_BIN, sha256 $(sha256sum "$ALT_RUN_BIN" | cut -c1-16), for the x sides"
fi
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
# no upgrade left running under the runs
while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
    sleep 10
done
sudo -n cpupower frequency-set -g performance > /dev/null
note "held: shoal-tmdb (was $node) and the timers stopped, governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor) (was $was)"
# a tracer's seconds: the node's start, the warmup and the window, with room over; it is stopped as its run ends
TRACE_SECS=$((WARMUP + SECS + 90))
round=1
while [ "$round" -le "$ROUNDS" ]; do
    # the sides in turn, the first moving on by one a round
    order=$(echo $SIDES | tr ' ' '\n' | awk -v n="$(echo $SIDES | wc -w)" -v r="$round" \
        '{ s[NR-1] = $0 } END { for (i = 0; i < n; i++) print s[(i + r - 1) % n] }')
    for side in $order; do
        run=$RUNS/$side-r$round
        # the tree's build, or the other for a side named with an x
        bin=$RUN_BIN
        case "$side" in x*) bin=$ALT_RUN_BIN ;; esac
        rm -rf "$DATA"; mkdir -p "$DATA"
        # the run started stopped, so its pid is known and traced before it runs a line of its own
        # shellcheck disable=SC2046,SC2016
        sh -c 'kill -STOP $$; exec "$@"' sh env $(side_env "$side") MIMALLOC_GENERIC_COLLECT=1000000 MIMALLOC_VERBOSE=1 \
            SHOAL_MERGE_HOLD_DIR=$DATA SHOAL_MERGE_HOLD_ALLOCATOR=mimalloc \
            MERGE_HOLD_SIDES=on MERGE_HOLD_DEPTHS=$DEPTH MERGE_HOLD_ROUNDS=1 MERGE_HOLD_WARMUP=$WARMUP \
            MERGE_HOLD_SECS=$SECS MERGE_HOLD_LABEL=europa \
            "$bin" --ignored --nocapture --exact what_a_merge_holds > "$run.txt" 2>&1 &
        pid=$!
        sleep 0.2
        sudo -n BPFTRACE_PERF_RB_PAGES=1024 taskset -c "$TRACE_CPUS" bpftrace -q -o "$run.trace" \
            "$TRACE" "$pid" "$MASK" "$TRACE_SECS" "$GAP_US" "$bin" > "$run.bterr" 2>&1 &
        tracer=$!
        # the tracer attached once it has printed its first second, at most 30 s
        waited=0
        while [ ! -s "$run.trace" ] && [ "$waited" -lt 300 ]; do
            sleep 0.1
            waited=$((waited + 1))
        done
        [ -s "$run.trace" ] || note "$side r$round: the tracer printed nothing in 30 s"
        kill -CONT "$pid"
        sleep 1
        # the settings the run was started with, read from its own environment
        tr '\0' '\n' < "/proc/$pid/environ" 2> /dev/null | grep '^MIMALLOC_' > "$run.env"
        wait "$pid"
        status=$?
        sudo -n pkill -INT -x bpftrace
        wait "$tracer"
        grep '^MERGE_HOLD ' "$run.txt" | sed 's/^MERGE_HOLD //' > "$run.jsonl"
        note "$side r$round exit $status, $(wc -l < "$run.jsonl") line, $(grep -c '^b ' "$run.trace") bursts past 50 µs, env $(tr '\n' ' ' < "$run.env")"
        sleep "$REST"
    done
    round=$((round + 1))
done
note "$NAME done"
