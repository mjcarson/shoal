#!/bin/sh
# O218's in-process runs on europa: what_a_merge_holds (shoal/tests/merge_holds.rs), O192's harness at a node's
# allocator setting as O215 ran it, a cluster of one of four shards kept off physical cores 12 to 15 with the client
# on cpus 12 to 15, `on` at DEPTH in flight, ROUNDS_EACH runs a process, each a fresh node with a 10 s warmup and a
# 30 s window, one JSON line a run (MERGE_HOLD) carrying what the host's memory did around it: /proc/vmstat's
# compaction, huge-page fault, direct reclaim and swap counters, its free 2 MiB blocks, the process's huge pages and
# the host's THP settings. A process's first run starts its heap cold and the runs after it warm.
#
# Each side is a process of its own, run in ORDER:
#   huge    as deployed: mimalloc madvises its arenas for huge pages (allow_large_os_pages 2, its default), under the
#           host's THP `madvise` and `defrag` at `madvise`, so a fault in them may compact directly
#   small   MIMALLOC_ALLOW_LARGE_OS_PAGES=0: no arena madvised, so no huge page at all under `madvise` (O157's lever)
#   defer   as deployed, with the host's /sys/kernel/mm/transparent_hugepage/defrag at `defer` while the process
#           runs: a fault takes a free huge page or falls back to small ones and wakes kcompactd, never compacting
#           itself, and khugepaged collapses later. `madvise` is put back as the process ends and on every way out.
# Every side at a node's setting: mimalloc's collection every MIMALLOC_GENERIC_COLLECT slow allocations, 1,000,000
# (O194), its purge MIMALLOC_PURGE_DELAY ms after a free, 100 (item 353), from a budget of MIMALLOC_PURGE_BUDGET µs,
# 50 (O219), and MIMALLOC_VERBOSE=1, so each process's output holds the options mimalloc took.
#
# With TRACE=1 each process starts stopped, shoal-spike-scan/results/o218-polls.bt is put on the shards' cpus (every
# cpu but the client's 12 to 15 and their siblings 28 to 31) before it runs a line of its own, and it goes on: a P line
# for each poll past 1 ms of wall with what the kernel did inside it and its start, and at the end the kernel's
# stacks sampled in each, which report.py joins to long_polls_each by thread and start. bpftrace itself runs on cpus
# 11 and 27 and is stopped by its own pid as its process ends.
#
# Europa's tmdb node, the maintenance timers and the governor are held for the runs and put back on every way out;
# reef.service is never touched.
#
#   QUICK=1 ORDER="huge small defer" sh inproc.sh                  # each side once, a run a process, 3 s + 8 s
#   QUICK=1 TRACE=1 ORDER="huge small defer" NAME_SUFFIX=-traced sh inproc.sh
#   NAME=ab sh inproc.sh                                           # the A/B: four processes a side, three runs each
#   TRACE=1 ORDER="huge small defer" NAME=traced sh inproc.sh      # the attribution
#   FILL_BLOCKS=800 NAME=abfill sh inproc.sh                       # the A/B, each process begun on a host made full
#
# A side's stall needs the host's free 2 MiB blocks used up: a fault that finds one takes it without compacting. So
# with FILL_BLOCKS set, before each process the host's page cache is filled from files of FILL_DIRS (the Optane's
# build trees, never a store's data), each read once, until its free 2 MiB blocks (buddyinfo's order 9 and twice its
# order 10) are no more than FILL_BLOCKS, as europa holds them when its cache is full. It only reads, so what it
# fills is the host's to reclaim. A process's exit gives its memory back and a `defer` process's fallbacks wake
# kswapd and kcompactd, which leave the next process a host of free huge pages unless it is filled again (O218's
# first A/B, 2026-12-19). The runs stop if the host's swap in use passes FILL_SWAP_MIB.
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o218/inproc}
TARGET=${TARGET:-/optane/shoal-target}
DATA=/optane/o218
ORDER=${ORDER:-huge small defer defer small huge huge small defer defer small huge}
DEPTH=${DEPTH:-256}
ROUNDS_EACH=${ROUNDS_EACH:-3}
WARMUP=${WARMUP:-10}
SECS=${SECS:-30}
REST=${REST:-20}
NAME=${NAME:-runs}
TRACE=${TRACE:-0}
FILL_BLOCKS=${FILL_BLOCKS:-}
FILL_DIRS=${FILL_DIRS:-/optane/shoal-target /optane/shoal-target-fp /optane/shoal-target-o164 /optane/shoal-target-o200a}
FILL_SWAP_MIB=${FILL_SWAP_MIB:-7680}
if [ "${QUICK:-0}" = 1 ]; then
    ROUNDS_EACH=1 WARMUP=3 SECS=8 REST=2 NAME=quick${NAME_SUFFIX:-}
fi
DEFRAG=/sys/kernel/mm/transparent_hugepage/defrag
# the shards' cpus, every cpu but the client's 12 to 15 and their siblings 28 to 31, and the tracer's own
MASK=268374015
TRACE_CPUS=11,27
RUNS=$OUT/$NAME
mkdir -p "$RUNS"
note() {
    echo "$(date -Is) $1" >> "$OUT/summary.txt"
}
# the settings a side adds to a node's, as the environment's assignments
side_env() {
    case "$1" in
        huge) echo "" ;;
        small) echo "MIMALLOC_ALLOW_LARGE_OS_PAGES=0" ;;
        defer) echo "" ;;
        *) echo "unknown side $1" >&2; exit 1 ;;
    esac
}
# the host's defrag a side runs under
side_defrag() {
    case "$1" in
        defer) echo defer ;;
        *) echo madvise ;;
    esac
}
# the word the host's defrag brackets
defrag_now() {
    sed -n 's/.*\[\(.*\)\].*/\1/p' "$DEFRAG"
}
# the host's free 2 MiB blocks: buddyinfo's order 9 and twice its order 10, over every zone
free_blocks() {
    awk '{ n += $14 + 2 * $15 } END { print n }' /proc/buddyinfo
}
# the host's memory as a note reads it: free, cached and swap in use, in MiB
memory_now() {
    awk '/^MemFree:/ { f = $2 } /^Cached:/ { c = $2 } /^SwapTotal:/ { t = $2 } /^SwapFree:/ { s = $2 }
        END { printf "free %d MiB, cached %d MiB, swap used %d MiB", f / 1024, c / 1024, (t - s) / 1024 }' /proc/meminfo
}
# the host's swap in use, in MiB
swap_used() {
    awk '/^SwapTotal:/ { t = $2 } /^SwapFree:/ { s = $2 } END { print int((t - s) / 1024) }' /proc/meminfo
}
# the host's page cache filled from the next files of the list, each read once, until its free 2 MiB blocks are no
# more than FILL_BLOCKS or every file has been read once; where the list stopped is kept for the next fill
fill() {
    [ -n "$FILL_BLOCKS" ] || return 0
    list=$OUT/fill-files.txt
    [ -s "$list" ] || find $FILL_DIRS -type f -size +8M 2> /dev/null > "$list"
    total=$(wc -l < "$list")
    next=$(cat "$OUT/fill-next.txt" 2> /dev/null || echo 1)
    before=$(free_blocks)
    files=0
    while [ "$(free_blocks)" -gt "$FILL_BLOCKS" ] && [ "$files" -lt "$total" ]; do
        cat "$(sed -n "${next}p" "$list")" > /dev/null 2>&1
        next=$((next % total + 1))
        files=$((files + 1))
    done
    echo "$next" > "$OUT/fill-next.txt"
    note "filled: $files files read, free 2 MiB blocks $before to $(free_blocks), $(memory_now)"
}
for side in $ORDER; do side_env "$side" > /dev/null || exit 1; done
was=$(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor)
was_defrag=$(defrag_now)
node=$(systemctl is-active shoal-tmdb)
tracer=
# the tracer stopped by its own pid, the host's defrag, the governor, the timers and the node put back as they were
# found, the scratch directory removed
restore() {
    trap - EXIT INT TERM
    if [ -n "$tracer" ]; then
        sudo -n kill -INT "$tracer" 2> /dev/null
    fi
    echo "$was_defrag" | sudo -n tee "$DEFRAG" > /dev/null
    rm -rf "$DATA"
    sudo -n cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    if [ "$node" = active ]; then
        sudo -n systemctl start shoal-tmdb
    fi
    note "restored: defrag $(defrag_now), governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)"
}
cd "$REPO"
note "$NAME at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto shoal-derive || echo " with changes, diff sha256 $(git diff HEAD -- shoal shoal-core shoal-proto shoal-derive | sha256sum | cut -c1-16)"): order $ORDER, depth $DEPTH, fill to ${FILL_BLOCKS:-none} free 2 MiB blocks, $ROUNDS_EACH runs a process, ${WARMUP}s + ${SECS}s, rest ${REST}s, trace $TRACE, mimalloc's collection every ${MIMALLOC_GENERIC_COLLECT:-1000000} slow allocations and its purge ${MIMALLOC_PURGE_DELAY:-100} ms after a free from a budget of ${MIMALLOC_PURGE_BUDGET:-50} µs, defrag $was_defrag, free 2 MiB blocks $(free_blocks), swap used $(free -m | awk '/^Swap/ { print $3 }') MiB, reef $(systemctl is-active reef)"
# the binary, built before anything is held, and copied aside
CARGO_TARGET_DIR=$TARGET cargo test --release -p shoal --test merge_holds --no-run > "$OUT/build-$NAME.log" 2>&1 || { echo "the build failed"; exit 1; }
BIN=$(sed -n 's/.*Executable tests\/merge_holds.rs (\(.*\))/\1/p' "$OUT/build-$NAME.log" | tail -1)
case "$BIN" in /*) ;; *) BIN=$REPO/$BIN ;; esac
[ -x "$BIN" ] || { echo "no binary in the build's log"; exit 1; }
mkdir -p "$OUT/bin"
cp "$BIN" "$OUT/bin/merge_holds-$NAME"
BIN=$OUT/bin/merge_holds-$NAME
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
# a tracer's seconds: every run's start, warmup and window, with room over; it is stopped as its process ends
TRACE_SECS=$((ROUNDS_EACH * (WARMUP + SECS + 20) + 60))
at=0
for side in $ORDER; do
    at=$((at + 1))
    run=$RUNS/$at-$side
    rm -rf "$DATA"; mkdir -p "$DATA"
    # never on a host whose swap is near full
    [ "$(swap_used)" -le "$FILL_SWAP_MIB" ] || { note "$at $side: swap used $(swap_used) MiB, past $FILL_SWAP_MIB: stopped"; exit 1; }
    # the host's cache filled, so its free huge-page blocks are as a full cache leaves them
    fill
    # the host's defrag for the side, read back
    echo "$(side_defrag "$side")" | sudo -n tee "$DEFRAG" > /dev/null
    [ "$(defrag_now)" = "$(side_defrag "$side")" ] || { note "$at $side: defrag reads $(defrag_now)"; exit 1; }
    note "$at $side: defrag $(defrag_now), free 2 MiB blocks $(free_blocks), $(memory_now)"
    # the process, started stopped where it is traced, so its pid is known and traced before it runs a line of its own
    # shellcheck disable=SC2046,SC2016
    sh -c 'if [ "$0" = 1 ]; then kill -STOP $$; fi; shift; exec "$@"' "$TRACE" _ env $(side_env "$side") \
        MIMALLOC_GENERIC_COLLECT=${MIMALLOC_GENERIC_COLLECT:-1000000} MIMALLOC_PURGE_DELAY=${MIMALLOC_PURGE_DELAY:-100} \
        MIMALLOC_PURGE_BUDGET=${MIMALLOC_PURGE_BUDGET:-50} MIMALLOC_VERBOSE=1 \
        SHOAL_MERGE_HOLD_DIR=$DATA SHOAL_MERGE_HOLD_ALLOCATOR=mimalloc \
        MERGE_HOLD_SIDES=on MERGE_HOLD_DEPTHS=$DEPTH MERGE_HOLD_ROUNDS=$ROUNDS_EACH MERGE_HOLD_WARMUP=$WARMUP \
        MERGE_HOLD_SECS=$SECS MERGE_HOLD_LABEL=europa-$side \
        "$BIN" --ignored --nocapture --exact what_a_merge_holds > "$run.txt" 2>&1 &
    pid=$!
    if [ "$TRACE" = 1 ]; then
        sleep 0.2
        sudo -n BPFTRACE_PERF_RB_PAGES=1024 BPFTRACE_MAX_MAP_KEYS=262144 taskset -c "$TRACE_CPUS" bpftrace -q -o "$run.trace" \
            "$REPO/shoal-spike-scan/results/o218-polls.bt" "$pid" "$MASK" "$TRACE_SECS" "$BIN" > "$run.bterr" 2>&1 &
        tracer=$!
        # the tracer attached once it has printed its first second, at most 60 s
        waited=0
        while [ ! -s "$run.trace" ] && [ "$waited" -lt 600 ]; do
            sleep 0.1
            waited=$((waited + 1))
        done
        [ -s "$run.trace" ] || note "$at $side: the tracer printed nothing in 60 s"
        kill -CONT "$pid"
    fi
    sleep 1
    # the settings the process was started with, read from its own environment
    tr '\0' '\n' < "/proc/$pid/environ" 2> /dev/null | grep '^MIMALLOC_' > "$run.env"
    wait "$pid"
    status=$?
    if [ -n "$tracer" ]; then
        sudo -n kill -INT "$tracer" 2> /dev/null
        wait "$tracer"
        tracer=
    fi
    # the host's defrag back as found before the rest
    echo "$was_defrag" | sudo -n tee "$DEFRAG" > /dev/null
    grep '^MERGE_HOLD ' "$run.txt" | sed 's/^MERGE_HOLD //' > "$run.jsonl"
    traced=
    if [ "$TRACE" = 1 ]; then
        traced=", $(grep -c '^P ' "$run.trace") polls past 1 ms of wall traced, $(grep -c '^@stacks\[' "$run.trace") stacks"
    fi
    note "$at $side exit $status, $(wc -l < "$run.jsonl") runs$traced, env $(tr '\n' ' ' < "$run.env"), defrag back to $(defrag_now)"
    sleep "$REST"
done
note "$NAME done"
