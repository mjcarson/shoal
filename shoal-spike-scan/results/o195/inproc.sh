#!/bin/sh
# O195's in-process sweep on europa: what_a_merge_holds (shoal/tests/merge_holds.rs), X21's writes leg in the product's
# tree, a cluster of one of four shards kept off physical cores 12 to 15 with the client on cpus 12 to 15, new 1 KiB
# partitions DEPTH in flight through a warmup and a window. Each side is a setting of mimalloc's, so every run is a
# process of its own, started stopped so that bpftrace's o195-bursts.bt is on its threads before it runs: every burst
# of returns (MADV_DONTNEED, MADV_FREE and munmap back to back, each begun within GAP_US of the last one's end) of the
# node's on the cpus no client runs on, each past 50 µs with its span, its calls, its bytes and its cpu, every other
# madvise past 50 µs, and a line a second of their counts, the bytes returned, the TLB shootdowns and the faults. The
# run's line carries its window on the monotonic clock, which inproc-report.py cuts the trace to. Europa's tmdb node, the maintenance timers and the
# governor are held for the runs and put back on every way out; reef.service is never touched.
#
#   QUICK=1 sh inproc.sh          # one round, a 3 s warmup and an 8 s window, to prove every side runs
#   sh inproc.sh                  # four rounds of every side, the order moving on by one a round
#   SIDES=d100,x0 ROUNDS=8 NAME=pair sh inproc.sh
#   OUT=<dir> TARGET=/optane/shoal-target-fp BUILDS=v2 SIDES=d100 ROUNDS=2 NAME=callers \
#       TRACE=shoal-spike-scan/results/o195-burst-callers.bt \
#       RUSTFLAGS="-Ctarget-cpu=native -Cforce-frame-pointers=yes" CFLAGS=-fno-omit-frame-pointer sh inproc.sh
#                                 # the bursts' callers, on a build with frame pointers
#
# The sides (every one at MIMALLOC_GENERIC_COLLECT=1000000, as deployed since O194, and MIMALLOC_VERBOSE=1, so its
# output holds the options mimalloc took):
#   d100    v2, PURGE_DELAY=100, every deployed node's (item 353)
#   off     v2, PURGE_DELAY=-1, nothing returned: the floor, which a deployed node may not run (Resolved #149)
#   x0      v2, 100 and PURGE_EXTEND_DELAY=0: a segment's pending purge no longer put off by each free
#   d50, d25, d10   v2, shorter delays
#   free    v2, 100 and PURGE_DECOMMITS=0: returned by MADV_FREE, which statm counts until the kernel reclaims it
#   nothp   v2, 100 and ALLOW_LARGE_OS_PAGES=0: no arena madvised for huge pages, so no return splits one
#   v3      mimalloc v3 (the crate's `v3` feature) at its defaults, a purge delay of 1000 ms
#   v3d100  mimalloc v3 at PURGE_DELAY=100
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o195/inproc}
TARGET=${TARGET:-/optane/shoal-target}
DATA=/optane/o195
SIDES=$(echo "${SIDES:-d100,off,x0,d50,d25,d10,free,nothp,v3,v3d100}" | tr ',' ' ')
DEPTH=${DEPTH:-256}
ROUNDS=${ROUNDS:-4}
WARMUP=${WARMUP:-10}
SECS=${SECS:-30}
REST=${REST:-20}
NAME=${NAME:-runs}
# the gap past which a thread's next return begins a burst of its own, µs: mimalloc's returns of one segment's ranges
# follow each other with a bitmask's iteration between
GAP_US=${GAP_US:-20}
# the trace each run takes, its arguments the run's pid, the cpus, its seconds, the gap and the run's program:
# o195-bursts.bt's bursts, o195-burst-callers.bt's stacks of the returns, or o195-page-frees.bt's of the pages emptied
TRACE=${TRACE:-shoal-spike-scan/results/o195-bursts.bt}
# the builds made, of mimalloc v2 and v3; RUSTFLAGS and CFLAGS reach both from the environment
BUILDS=${BUILDS:-v2 v3}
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
        x0) echo "MIMALLOC_PURGE_DELAY=100 MIMALLOC_PURGE_EXTEND_DELAY=0" ;;
        d50) echo "MIMALLOC_PURGE_DELAY=50" ;;
        d25) echo "MIMALLOC_PURGE_DELAY=25" ;;
        d10) echo "MIMALLOC_PURGE_DELAY=10" ;;
        free) echo "MIMALLOC_PURGE_DELAY=100 MIMALLOC_PURGE_DECOMMITS=0" ;;
        nothp) echo "MIMALLOC_PURGE_DELAY=100 MIMALLOC_ALLOW_LARGE_OS_PAGES=0" ;;
        v3) echo "" ;;
        v3d100) echo "MIMALLOC_PURGE_DELAY=100" ;;
        *) echo "unknown side $1" >&2; exit 1 ;;
    esac
}
# the binary a side runs, by its mimalloc
side_bin() {
    case "$1" in
        v3*) echo "$OUT/bin/merge_holds-v3" ;;
        *) echo "$OUT/bin/merge_holds-v2" ;;
    esac
}
for side in $SIDES; do side_env "$side" > /dev/null || exit 1; done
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
note "$NAME at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto shoal-derive || echo " with changes, diff sha256 $(git diff HEAD -- shoal shoal-core shoal-proto shoal-derive | sha256sum | cut -c1-16)"): sides $SIDES, depth $DEPTH, $ROUNDS rounds, ${WARMUP}s + ${SECS}s, rest ${REST}s, gap ${GAP_US} µs, trace $TRACE, builds $BUILDS, RUSTFLAGS ${RUSTFLAGS:-none}, CFLAGS ${CFLAGS:-none}, reef $(systemctl is-active reef)"
# the two binaries, built before anything is held, each copied aside: mimalloc v2 as every node links it, and v3
mkdir -p "$OUT/bin"
for build in $BUILDS; do
    features=
    [ "$build" = v3 ] && features="--features mimalloc/v3"
    # shellcheck disable=SC2086
    CARGO_TARGET_DIR=$TARGET cargo test --release -p shoal --test merge_holds $features --no-run > "$OUT/build-$NAME-$build.log" 2>&1 \
        || { echo "the $build build failed"; exit 1; }
    BIN=$(sed -n 's/.*Executable tests\/merge_holds.rs (\(.*\))/\1/p' "$OUT/build-$NAME-$build.log" | tail -1)
    case "$BIN" in /*) ;; *) BIN=$REPO/$BIN ;; esac
    [ -x "$BIN" ] || { echo "no $build binary in the build's log"; exit 1; }
    cp "$BIN" "$OUT/bin/merge_holds-$build"
    note "binary $build $BIN, sha256 $(sha256sum "$OUT/bin/merge_holds-$build" | cut -c1-16)"
done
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
        rm -rf "$DATA"; mkdir -p "$DATA"
        # the run started stopped, so its pid is known and traced before it runs a line of its own
        # shellcheck disable=SC2046,SC2016
        sh -c 'kill -STOP $$; exec "$@"' sh env $(side_env "$side") MIMALLOC_GENERIC_COLLECT=1000000 MIMALLOC_VERBOSE=1 \
            SHOAL_MERGE_HOLD_DIR=$DATA SHOAL_MERGE_HOLD_ALLOCATOR=mimalloc \
            MERGE_HOLD_SIDES=on MERGE_HOLD_DEPTHS=$DEPTH MERGE_HOLD_ROUNDS=1 MERGE_HOLD_WARMUP=$WARMUP \
            MERGE_HOLD_SECS=$SECS MERGE_HOLD_LABEL=europa \
            "$(side_bin "$side")" --ignored --nocapture --exact what_a_merge_holds > "$run.txt" 2>&1 &
        pid=$!
        sleep 0.2
        sudo -n BPFTRACE_PERF_RB_PAGES=1024 taskset -c "$TRACE_CPUS" bpftrace -q -o "$run.trace" \
            "$TRACE" "$pid" "$MASK" "$TRACE_SECS" "$GAP_US" "$(side_bin "$side")" > "$run.bterr" 2>&1 &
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
