#!/bin/sh
# X21's in-process legs on one lab host (docs/src/future-work/scans/spikes.md, X21): copied to the host as
# host.sh into DIR beside the spike's znver1 driver `x21`, and run there in a unit of its own by
# x21-lab.sh. Each run starts a cluster of one in the driver's own process on a scratch directory of the
# host's SSD (SSD) and its disk (HDD), measures one side and arm, prints one JSON line a record, and exits:
#
#   writes   insert100 and insert256 on the four sides (placed, off, on, probe), WRITE_ROUNDS rounds
#   mixes    rw50 and update100 on the four sides, MIX_ROUNDS rounds
#   timed    insert100 on and probe with each apply's index work timed, MIX_ROUNDS rounds
#   pages    the pages leg's four layouts (day ssd, day mixed, day disk, sensor mixed), PAGE_ROUNDS rounds; PAGE_LAYOUTS
#            names some by their place in that list (comma separated, 0 day ssd), all four unless it is set
#            I467: PAGE_ARMS runs only the archived arms it names, in its order (name:in_flight, comma separated:
#            covering:1,each:16), and PAGE_SKIP_CHECK=1 reads nothing between the restarts and them
#   trace    item 434: insert256 on and off, TRACE_ROUNDS rounds, each run with a tracer beside it as TRACE_PLAN says
#            (events: bpftrace's interrupts, softirqs, vectors, timers, task work and syscalls on the shards' cpus,
#            the cpus' SMIs and the APU's clocks each second; probes: probe.c on spare cpus of both CCDs, timing
#            dependent loads through memory and multiplies in registers continuously, and the APU's clocks; samples:
#            bpftrace's timer samples of the shards' instruction pointers; none: nothing beside it)
#   pin      item 434: insert256 on, PIN_ROUNDS rounds, the two sides of PIN_SIDES in turn by round, each run with
#            the probes and the APU's clocks beside it: none, latency (/dev/cpu_dma_latency held at PIN_LATENCY_US,
#            so no idle cpu enters a state slower to leave) or dpm:<level> (the APU's DPM level)
#
# Every side's order and every layout's turns by round. The tmdb node, the maintenance timers and the
# governor are held for the run and put back on every way out, and the scratch directories removed; every
# change is appended to DIR/host-changes.txt. Every run is short of the 970 EVO's change of flush with a
# rest between (Resolved #351); a pages leg's load runs past it, and its arms read.
set -u
DIR=${DIR:-/var/tmp/x21}
DRIVER=${DRIVER:-$DIR/x21}
SSD=${SSD:?the scratch directory on the SSD, an x21 one}
HDD=${HDD:?the scratch directory on the disk, an x21 one}
DEVICE=${DEVICE:-nvme0n1}
DISK=${DISK:-sda}
SHARDS=${SHARDS:-4}
EXCLUDE=${EXCLUDE:-12,13,14,15}
CLIENT=${CLIENT:-12,13,14,15}
LABEL=${LABEL:-$(hostname)}
MEMORY=${MEMORY:-6GiB}
REST=${REST:-20}
WRITE_ROUNDS=${WRITE_ROUNDS:-8}
MIX_ROUNDS=${MIX_ROUNDS:-4}
PAGE_ROUNDS=${PAGE_ROUNDS:-4}
PAGE_LAYOUTS=$(echo "${PAGE_LAYOUTS:-0 1 2 3}" | tr ',' ' ')
LEGS=$(echo "${LEGS:-writes mixes timed pages}" | tr ',' ' ')
QF=
[ -n "${QUICK:-}" ] && QF=--quick && WRITE_ROUNDS=1 && MIX_ROUNDS=1 && PAGE_ROUNDS=1 && REST=2
# the allocator's purge delay every deployed node's unit runs with (shoaladm's ALLOCATOR_PURGE_DELAY_MS, item 353's
# fix), so the driver's node frees and faults memory as a node does, not inside its steps; X21 ran at 100 ms.
# M27's first step (2026-11-20): at 100 ms a shard returns what it freed in bursts of dozens of ranges, up to 64 MiB
# and 3.7 ms a burst, inside whatever poll frees as the delay runs out (O195), so M27's last rerun ran every side with
# the purge off (-1), which a deployed node may not (Resolved #149); PURGE_DELAY=100 runs X21's
export MIMALLOC_PURGE_DELAY=${PURGE_DELAY:--1}
# M27's first step (2026-11-20): mimalloc walks a thread's whole heap every GENERIC_COLLECT of its slow allocations, 10,000
# by default, about 600 µs a walk on a loaded shard and some thirty walks a second, landing in whatever poll allocates
# (O194); every side of M27's rerun ran at the ceiling, 1,000,000, which deployed nodes do not set yet
export MIMALLOC_GENERIC_COLLECT=${GENERIC_COLLECT:-1000000}
# item 434 (2026-11-22): every index poll past LONGPOLL_NS of its own cpu, and either control's stretch past 100 µs,
# logged to host.log with its cpu and its monotonic window, which the trace leg's events are lined up with
export SHOAL_SPIKE_LONGPOLL_NS=${LONGPOLL_NS:-100000}
TRACE_ROUNDS=${TRACE_ROUNDS:-10}
# a round's tracer by its number, comma separated so a unit's environment carries it, the kinds interleaved so no
# drift of the host's over the run lands on one kind alone
TRACE_PLAN=$(echo "${TRACE_PLAN:-events,probes,none,samples,events,probes,none,samples,events,probes}" | tr ',' ' ')
PIN_ROUNDS=${PIN_ROUNDS:-4}
# the two sides a pin round runs, the first first in odd rounds
PIN_SIDES=$(echo "${PIN_SIDES:-latency,none}" | tr ',' ' ')
# the most exit latency an idle state may have while a latency pin holds, µs: C1's 1 and not C2's 18 or C3's 350
PIN_LATENCY_US=${PIN_LATENCY_US:-10}
[ -n "${QUICK:-}" ] && TRACE_ROUNDS=4 && TRACE_PLAN="events probes samples none" && PIN_ROUNDS=1
# the cpus a tracer and a sampler run on, no shard's, no client's and no probe's
TRACE_CPUS=${TRACE_CPUS:-11,27}
# item 434: the probes a probes round runs, each <kind>:<cpu>, a memory probe and a register one on each CCD
PROBES=$(echo "${PROBES:-mem:6,alu:7,mem:9,alu:10}" | tr ',' ' ')
# the gap past which a probe keeps a stretch, ns
PROBE_BOUND=${PROBE_BOUND:-20000}
# the APU's DPM level every leg runs under, where the host has one (item 434); empty leaves it as it was found
GPU_LEVEL=${GPU_LEVEL:-}
GPU=${GPU:-/sys/class/drm/card1/device}
OUTDIR=$DIR/runs
TRACEDIR=$DIR/trace
mkdir -p "$OUTDIR" "$TRACEDIR"
case $SSD in *x21*) ;; *) echo "SSD=$SSD is not an x21 scratch directory" >&2; exit 1 ;; esac
case $HDD in *x21*) ;; *) echo "HDD=$HDD is not an x21 scratch directory" >&2; exit 1 ;; esac

# say what this host was changed by and when
note() {
    echo "$(date -u +%FT%TZ) $(hostname): $1" >> "$DIR/host-changes.txt"
}

was=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# item 434: the APU's DPM level as it was found, where the host has one
gpu_was=
[ -r "$GPU/power_dpm_force_performance_level" ] && gpu_was=$(cat "$GPU/power_dpm_force_performance_level")
# item 434: the tracers and samplers beside a run, stopped on every way out
TRACERS=
# the governor, the timers, the node and the APU's DPM level put back as they were found, every tracer stopped, the
# scratch directories removed
restore() {
    trap - EXIT INT TERM
    stop_tracers
    # a latency pin let go: its holder's descriptor closed ends its request
    if [ -n "$PIN_HOLDER" ]; then
        sudo kill -INT "$PIN_HOLDER" 2> /dev/null
        wait "$PIN_HOLDER" 2> /dev/null
        note "/dev/cpu_dma_latency let go"
    fi
    if [ -n "$gpu_was" ] && [ "$(cat "$GPU/power_dpm_force_performance_level")" != "$gpu_was" ]; then
        echo "$gpu_was" | sudo tee "$GPU/power_dpm_force_performance_level" > /dev/null
        note "APU DPM level $gpu_was"
    fi
    sudo rm -rf "$SSD" "$HDD"
    note "$SSD and $HDD removed"
    sudo cpupower frequency-set -g "$was" > /dev/null 2>&1
    note "governor $was"
    sudo systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    note "e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer started"
    if [ "$node" = active ]; then
        sudo systemctl start shoal-tmdb
        note "shoal-tmdb started"
    fi
    echo "restored: governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb)${gpu_was:+, APU DPM level $(cat "$GPU/power_dpm_force_performance_level")}"
}

# item 434: stop every tracer and sampler started beside a run, each by the signal that has it write what it holds
stop_tracers() {
    for st_pid in $TRACERS; do
        sudo kill -INT "$st_pid" 2> /dev/null
    done
    for st_pid in $TRACERS; do
        wait "$st_pid" 2> /dev/null
    done
    TRACERS=
}

# item 434: set the APU's DPM level, noted, stopped by name if the host has none or refuses it
#
# $1: the level, as power_dpm_force_performance_level takes it
set_gpu() {
    [ -n "$gpu_was" ] || { echo "this host has no APU DPM level at $GPU" >&2; exit 1; }
    [ "$(cat "$GPU/power_dpm_force_performance_level")" = "$1" ] && return 0
    echo "$1" | sudo tee "$GPU/power_dpm_force_performance_level" > /dev/null || { echo "the DPM level $1 was refused" >&2; exit 1; }
    note "APU DPM level $1 (was $gpu_was)"
}

# item 434: the process holding a latency pin, which the kernel lets go of with its descriptor however it ends
PIN_HOLDER=
cat > "$DIR/latency.py" <<'EOF'
"""Item 434: hold /dev/cpu_dma_latency at a bound, in µs, until stopped; the request ends with the descriptor"""
import os
import signal
import struct
import sys

held = os.open("/dev/cpu_dma_latency", os.O_WRONLY)
os.write(held, struct.pack("i", int(sys.argv[1])))
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
while True:
    signal.pause()
EOF

# item 434: what a pin holds, read over two seconds while nothing runs: an idle cpu's entries of each idle state, and
# the APU's DPM level and memory clock
pin_check() {
    pc_before=$(cat /sys/devices/system/cpu/cpu24/cpuidle/state*/usage | tr '\n' ' ')
    sleep 2
    pc_after=$(cat /sys/devices/system/cpu/cpu24/cpuidle/state*/usage | tr '\n' ' ')
    echo "cpu24's entries of each idle state, two seconds apart: $pc_before-> $pc_after"
    echo "APU DPM level $(cat "$GPU/power_dpm_force_performance_level" 2> /dev/null), memory clock $(grep '\*' "$GPU/pp_dpm_mclk" 2> /dev/null | head -1)"
}

# item 434: set a pin before a run, noted, what it holds read into the trace folder under the run's tag
#
# $1: none, latency or dpm:<level>; $2: the run's tag
pin_set() {
    case $1 in
        none) ;;
        latency)
            sudo python3 -I "$DIR/latency.py" "$PIN_LATENCY_US" &
            PIN_HOLDER=$!
            note "/dev/cpu_dma_latency held at $PIN_LATENCY_US µs"
            sleep 1 ;;
        dpm:*) set_gpu "${1#dpm:}" ;;
        *) echo "no pin $1" >&2; exit 1 ;;
    esac
    pin_check > "$TRACEDIR/$2.pin"
}

# item 434: let a pin go after its run, and the APU's DPM level back to the one every leg runs under
pin_clear() {
    if [ -n "$PIN_HOLDER" ]; then
        sudo kill -INT "$PIN_HOLDER" 2> /dev/null
        wait "$PIN_HOLDER" 2> /dev/null
        PIN_HOLDER=
        note "/dev/cpu_dma_latency let go"
    fi
    [ -z "$gpu_was" ] || set_gpu "${GPU_LEVEL:-$gpu_was}"
}

# item 434: the APU's current clocks each second on the monotonic clock, until stopped, on the tracers' cpus
#
# $1: the file the readings are appended to
clocks() {
    [ -n "$gpu_was" ] || return 0
    taskset -c "$TRACE_CPUS" python3 -I "$DIR/clocks.py" "$GPU" "$1" &
    TRACERS="$TRACERS $!"
}
cat > "$DIR/clocks.py" <<'EOF'
"""Item 434: the APU's memory, SoC and fabric clocks each second, each read beside the monotonic clock"""
import signal
import sys
import time

GPU, OUT = sys.argv[1], sys.argv[2]
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))


def current(name):
    """The level a DPM table marks as current, or ? where it marks none or cannot be read"""
    try:
        with open(f"{GPU}/pp_dpm_{name}") as table:
            return next((line.split(":", 1)[1].split("*")[0].strip() for line in table if "*" in line), "?")
    except OSError:
        return "?"


with open(OUT, "a", buffering=1) as out:
    while True:
        clocks = " ".join(f"{name}={current(name)}" for name in ("mclk", "fclk", "socclk"))
        out.write(f"{time.monotonic_ns()} {clocks}\n")
        time.sleep(1)
EOF

# item 434: the probes, built here from probe.c beside this script where a trace or a pin leg will run them
case " $LEGS " in
    *" trace "*|*" pin "*)
        gcc -O2 -o "$DIR/probe" "$DIR/probe.c" || { echo "the probe did not build from $DIR/probe.c" >&2; exit 1; } ;;
esac

# item 434: start every probe of PROBES, each writing its gaps under a run's tag once it is stopped
#
# $1: the run's tag
probes() {
    for pr_probe in $PROBES; do
        pr_kind=${pr_probe%%:*}
        pr_cpu=${pr_probe#*:}
        "$DIR/probe" "$pr_cpu" "$pr_kind" "$PROBE_BOUND" "$TRACEDIR/$1.probe-$pr_kind-$pr_cpu" &
        TRACERS="$TRACERS $!"
    done
}

# item 434: the cpus a driver's shards are pinned to, read from its threads once its pool has started: each thread
# allowed one cpu, none of the client's and none of the control's
#
# $1: the driver's pid
shard_cpus() {
    sc_try=0
    while [ $sc_try -lt 240 ]; do
        sc_cpus=$(for sc_task in /proc/"$1"/task/*; do
            sc_cpu=$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' "$sc_task/status" 2> /dev/null)
            sc_name=$(cat "$sc_task/comm" 2> /dev/null)
            case $sc_cpu in *,*|*-*|'') continue ;; esac
            case ",$CLIENT," in *",$sc_cpu,"*) continue ;; esac
            case $sc_name in shoal-control*|openraft-rt*) continue ;; esac
            echo "$sc_cpu"
        done | sort -nu | tr '\n' ' ')
        [ "$(echo $sc_cpus | wc -w)" -ge "$SHARDS" ] && { echo $sc_cpus; return 0; }
        kill -0 "$1" 2> /dev/null || return 1
        sleep 0.5
        sc_try=$((sc_try + 1))
    done
    return 1
}

# item 434: the bpftrace program of a traced run, its cpus and process filled in
#
# $1: events or samples; $2: the driver's pid; the rest: the shards' cpus
trace_program() {
    tp_mode=$1; tp_pid=$2; shift 2
    tp_f=$(for tp_cpu in "$@"; do printf 'cpu == %s || ' "$tp_cpu"; done)
    tp_f="(${tp_f% || })"
    if [ "$tp_mode" = samples ]; then
        # the instruction pointer a timer sample found each shard at, kernel or user, symbolized afterwards
        printf '%s\n' "profile:hz:9973 /$tp_f && pid == $tp_pid/ { printf(\"S %d %d %llu %lx\\n\", cpu, tid, nsecs, reg(\"ip\")); }"
        return 0
    fi
    # every interrupt, softirq, vector, timer, task work and syscall on a shard's cpu timed, each of 10 µs or more
    # printed with its start on the monotonic clock: E <kind> <cpu> <what> <start> <ns>, F for a timer's function
    cat <<EOF
BEGIN { printf("B %llu\\n", nsecs); }
tracepoint:irq:irq_handler_entry /$tp_f/ { @hs[cpu] = nsecs; }
tracepoint:irq:irq_handler_exit /$tp_f && @hs[cpu]/ { \$d = nsecs - @hs[cpu]; @h["hard"] = hist(\$d); @n["hard", args.irq] = count(); if (\$d >= 10000) { printf("E hard %d %d %llu %llu\\n", cpu, args.irq, @hs[cpu], \$d); } \$gone = delete(@hs, cpu); }
tracepoint:irq:softirq_entry /$tp_f/ { @ss[cpu] = nsecs; }
tracepoint:irq:softirq_exit /$tp_f && @ss[cpu]/ { \$d = nsecs - @ss[cpu]; @h["soft"] = hist(\$d); @n["soft", args.vec] = count(); if (\$d >= 10000) { printf("E soft %d %d %llu %llu\\n", cpu, args.vec, @ss[cpu], \$d); } \$gone = delete(@ss, cpu); }
tracepoint:timer:timer_expire_entry /$tp_f/ { @ts[cpu] = nsecs; @tf[cpu] = args.function; }
tracepoint:timer:timer_expire_exit /$tp_f && @ts[cpu]/ { \$d = nsecs - @ts[cpu]; @h["timer"] = hist(\$d); if (\$d >= 10000) { printf("F timer %d %llu %llu %s\\n", cpu, @ts[cpu], \$d, ksym(@tf[cpu])); } \$gone = delete(@ts, cpu); }
tracepoint:timer:hrtimer_expire_entry /$tp_f/ { @hts[cpu] = nsecs; @htf[cpu] = args.function; }
tracepoint:timer:hrtimer_expire_exit /$tp_f && @hts[cpu]/ { \$d = nsecs - @hts[cpu]; @h["hrtimer"] = hist(\$d); if (\$d >= 10000) { printf("F hrtimer %d %llu %llu %s\\n", cpu, @hts[cpu], \$d, ksym(@htf[cpu])); } \$gone = delete(@hts, cpu); }
tracepoint:nmi:nmi_handler /$tp_f/ { \$d = (uint64)args.delta_ns; @h["nmi"] = hist(\$d); if (\$d >= 10000) { printf("E nmi %d 0 %llu %llu\\n", cpu, nsecs - \$d, \$d); } }
kprobe:task_work_run /$tp_f && pid == $tp_pid/ { @tw[tid] = nsecs; }
kretprobe:task_work_run /@tw[tid]/ { \$d = nsecs - @tw[tid]; @h["taskwork"] = hist(\$d); if (\$d >= 10000) { printf("E taskwork %d %d %llu %llu\\n", cpu, tid, @tw[tid], \$d); } \$gone = delete(@tw, tid); }
kprobe:tctx_task_work_run /$tp_f && pid == $tp_pid/ { @uw[tid] = nsecs; }
kretprobe:tctx_task_work_run /@uw[tid]/ { \$d = nsecs - @uw[tid]; @h["uringwork"] = hist(\$d); if (\$d >= 10000) { printf("E uringwork %d %d %llu %llu\\n", cpu, tid, @uw[tid], \$d); } \$gone = delete(@uw, tid); }
kprobe:fq_flush_timeout /$tp_f/ { @fq[cpu] = nsecs; }
kretprobe:fq_flush_timeout /$tp_f && @fq[cpu]/ { \$d = nsecs - @fq[cpu]; @h["fqflush"] = hist(\$d); printf("E fqflush %d 0 %llu %llu\\n", cpu, @fq[cpu], \$d); \$gone = delete(@fq, cpu); }
tracepoint:raw_syscalls:sys_enter /$tp_f && pid == $tp_pid/ { @se[tid] = nsecs; }
tracepoint:raw_syscalls:sys_exit /@se[tid]/ { \$d = nsecs - @se[tid]; @h["sys"] = hist(\$d); if (\$d >= 10000) { printf("E sys %d %d %llu %llu\\n", cpu, args.id, @se[tid], \$d); } \$gone = delete(@se, tid); }
tracepoint:sched:sched_switch /$tp_f/ { printf("W %d %llu %d %d\\n", cpu, nsecs, args.prev_pid, args.next_pid); }
tracepoint:tlb:tlb_flush /$tp_f/ { @n["tlb", args.reason] = count(); }
EOF
    for tp_vector in local_timer call_function call_function_single reschedule irq_work x86_platform_ipi thermal_apic \
        threshold_apic deferred_error_apic spurious_apic error_apic; do
        cat <<EOF
tracepoint:irq_vectors:${tp_vector}_entry /$tp_f/ { @v_${tp_vector}[cpu] = nsecs; }
tracepoint:irq_vectors:${tp_vector}_exit /$tp_f && @v_${tp_vector}[cpu]/ { \$d = nsecs - @v_${tp_vector}[cpu]; @h["${tp_vector}"] = hist(\$d); if (\$d >= 10000) { printf("E ${tp_vector} %d 0 %llu %llu\\n", cpu, @v_${tp_vector}[cpu], \$d); } \$gone = delete(@v_${tp_vector}, cpu); }
EOF
    done
    # the start times left behind are not figures
    printf 'END { clear(@hs); clear(@ss); clear(@ts); clear(@tf); clear(@hts); clear(@htf); clear(@tw); clear(@uw); clear(@fq); clear(@se);'
    for tp_vector in local_timer call_function call_function_single reschedule irq_work x86_platform_ipi thermal_apic \
        threshold_apic deferred_error_apic spurious_apic error_apic; do
        printf ' clear(@v_%s);' "$tp_vector"
    done
    printf ' }\n'
}

# item 434: say whether the root and the scratch directories have room for another run
roots_ok() {
    df --output=pcent / "$SSD" "$HDD" | tail -n +2 | tr -d ' %' | while read -r ro_used; do
        [ "$ro_used" -lt 90 ] || { echo "a root is ${ro_used}% full" >&2; exit 1; }
    done
}

# item 434: one run of the driver with a tracer beside it on its shards' cpus, its record appended to its file and
# the tracer's outputs in the trace folder under its tag, stopped by name if it fails
#
# $1: events, samples, clocks or none; $2: the run's tag; $3: the record's file; the rest: the driver's arguments
traced() {
    tr_mode=$1; tr_tag=$2; tr_out=$3; shift 3
    echo "== $(date -u +%FT%TZ) [$tr_mode $tr_tag] $*"
    roots_ok || exit 1
    "$DRIVER" "$@" --device "$DEVICE" --shards "$SHARDS" --exclude-cores "$EXCLUDE" --client-cpus "$CLIENT" \
        --memory "$MEMORY" --label "$LABEL" $QF >> "$OUTDIR/$tr_out.jsonl" &
    tr_driver=$!
    case $tr_mode in
        events|samples)
            tr_cpus=$(shard_cpus "$tr_driver") || { echo "the driver's shards were not found: $*" >&2; kill "$tr_driver"; exit 1; }
            # what the run was traced on: the shards' cpus, every thread's cpus, and where the driver's code lies
            echo "$tr_cpus" > "$TRACEDIR/$tr_tag.cpus"
            for tr_task in /proc/"$tr_driver"/task/*; do
                printf '%s %s %s\n' "${tr_task##*/}" "$(cat "$tr_task/comm")" \
                    "$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' "$tr_task/status")"
            done > "$TRACEDIR/$tr_tag.threads" 2> /dev/null
            cp "/proc/$tr_driver/maps" "$TRACEDIR/$tr_tag.maps"
            # shellcheck disable=SC2086
            trace_program "$tr_mode" "$tr_driver" $tr_cpus > "$TRACEDIR/$tr_tag.bt"
            # its messages kept beside its output: sudo hands a command's stderr on through its own stdout, the log's
            sudo BPFTRACE_PERF_RB_PAGES=1024 taskset -c "$TRACE_CPUS" bpftrace -q -o "$TRACEDIR/$tr_tag.trace" \
                "$TRACEDIR/$tr_tag.bt" > "$TRACEDIR/$tr_tag.bterr" 2>&1 &
            TRACERS="$TRACERS $!"
            if [ "$tr_mode" = events ]; then
                # each shard cpu's SMIs a second, counted, never sampled, the counting's start on the monotonic clock
                python3 -I -c 'import time; print(time.monotonic_ns())' > "$TRACEDIR/$tr_tag.smi-start"
                sudo taskset -c "$TRACE_CPUS" perf stat -A -x, -I 1000 -e ls_smi_rx -C "$(echo $tr_cpus | tr ' ' ',')" \
                    -o "$TRACEDIR/$tr_tag.smi" &
                TRACERS="$TRACERS $!"
                clocks "$TRACEDIR/$tr_tag.clocks"
            fi ;;
        clocks) clocks "$TRACEDIR/$tr_tag.clocks" ;;
        probes)
            # the probes from the driver's start, so every long window of the run has their gaps beside it
            probes "$tr_tag"
            clocks "$TRACEDIR/$tr_tag.clocks" ;;
        none) ;;
        *) echo "no tracer $tr_mode" >&2; kill "$tr_driver"; exit 1 ;;
    esac
    wait "$tr_driver"
    tr_status=$?
    stop_tracers
    [ "$tr_status" -eq 0 ] || { echo "failed: $*" >&2; exit 1; }
    sleep "$REST"
}

trap restore EXIT
trap 'exit 1' INT TERM
sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
note "shoal-tmdb (was $node), e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped"
# no upgrade left running under the run
while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
    sleep 10
done
sudo cpupower frequency-set -g performance > /dev/null
note "governor performance (was $was)"
sudo mkdir -p "$SSD" "$HDD" && sudo chown "$(id -un):$(id -gn)" "$SSD" "$HDD"
note "$SSD and $HDD made"
# item 434: the APU's DPM level every leg runs under, where one is named
[ -n "$GPU_LEVEL" ] && set_gpu "$GPU_LEVEL"

# the sides in a round's order: forward in odd rounds, back in even ones. SIDES names them, the four X21's legs ran
# unless set; M27's exit runs placed, off and on, since the product decides for itself when an insert probes
SIDES=$(echo "${SIDES:-placed off on probe}" | tr ',' ' ')
sides() {
    if [ $(($1 % 2)) -eq 1 ]; then echo $SIDES; else echo $SIDES | awk '{for (i = NF; i > 0; i--) printf "%s%s", $i, (i > 1 ? " " : "\n")}'; fi
}

# a pages leg's layout by its number: how its rows were loaded and where its roots are
combo() {
    case $1 in
        0) echo "day ssd" ;;
        1) echo "day mixed" ;;
        2) echo "day disk" ;;
        *) echo "sensor mixed" ;;
    esac
}

# one run of the driver, its record appended to its file, stopped by name if it fails
run() {
    rn_out=$1; shift
    echo "== $(date -u +%FT%TZ) $*"
    df --output=pcent / "$SSD" "$HDD" | tail -n +2 | tr -d ' %' | while read -r rn_used; do
        [ "$rn_used" -lt 90 ] || { echo "a root is ${rn_used}% full" >&2; exit 1; }
    done || exit 1
    "$DRIVER" "$@" --device "$DEVICE" --shards "$SHARDS" --exclude-cores "$EXCLUDE" --client-cpus "$CLIENT" \
        --memory "$MEMORY" --label "$LABEL" $QF >> "$OUTDIR/$rn_out.jsonl" || { echo "failed: $*" >&2; exit 1; }
    sleep "$REST"
}

for leg in $LEGS; do
    case $leg in
        writes)
            r=1
            while [ $r -le "$WRITE_ROUNDS" ]; do
                for arm in insert100 insert256; do
                    for side in $(sides $r); do
                        run "writes-$arm" writes --dir "$SSD/w" --side "$side" --arm "$arm" --round $r
                    done
                done
                r=$((r + 1))
            done ;;
        mixes)
            r=1
            while [ $r -le "$MIX_ROUNDS" ]; do
                for arm in rw50 update100; do
                    for side in $(sides $r); do
                        run "writes-$arm" writes --dir "$SSD/w" --side "$side" --arm "$arm" --round $r
                    done
                done
                r=$((r + 1))
            done ;;
        timed)
            r=1
            while [ $r -le "$MIX_ROUNDS" ]; do
                for side in $(echo "${TIMED_SIDES:-on probe}" | tr ',' ' '); do
                    run "timed-insert100" writes --dir "$SSD/w" --side "$side" --arm insert100 --round $r --timed
                done
                r=$((r + 1))
            done ;;
        pages)
            r=1
            while [ $r -le "$PAGE_ROUNDS" ]; do
                # the layouts named, all four unless PAGE_LAYOUTS names some, the first turned by the round so none
                # always runs first
                pl_count=$(echo $PAGE_LAYOUTS | wc -w)
                i=0
                while [ $i -lt "$pl_count" ]; do
                    set -- $(combo "$(echo $PAGE_LAYOUTS | cut -d' ' -f$(( (r - 1 + i) % pl_count + 1 )))")
                    # I467: the archived arms named alone and in order (PAGE_ARMS, name:in_flight a comma apart), and
                    # no check of the index before them (PAGE_SKIP_CHECK)
                    pg_extra=""
                    [ -n "${PAGE_ARMS:-}" ] && pg_extra="--archived-arms $PAGE_ARMS"
                    [ -n "${PAGE_SKIP_CHECK:-}" ] && pg_extra="$pg_extra --skip-check"
                    # shellcheck disable=SC2086
                    run "pages-$1-$2" pages --dir "$SSD/p" --disk-dir "$HDD/p" --disk-device "$DISK" \
                        --layout "$1" --place "$2" --round $r $pg_extra
                    i=$((i + 1))
                done
                r=$((r + 1))
            done ;;
        trace)
            r=1
            while [ $r -le "$TRACE_ROUNDS" ]; do
                # the round's tracer from the plan, nothing past its end, and on and off turned by the round
                tl_mode=$(echo $TRACE_PLAN | cut -d' ' -f"$r")
                [ -n "$tl_mode" ] || tl_mode=none
                for side in $(if [ $((r % 2)) -eq 1 ]; then echo "on off"; else echo "off on"; fi); do
                    traced "$tl_mode" "r$r-$side-$tl_mode" "trace-$tl_mode" writes --dir "$SSD/w" --side "$side" \
                        --arm insert256 --round $r
                done
                r=$((r + 1))
            done ;;
        pin)
            r=1
            while [ $r -le "$PIN_ROUNDS" ]; do
                # the two sides, the first first in odd rounds, each set before its run and let go after it
                if [ $((r % 2)) -eq 1 ]; then pl_sides=$PIN_SIDES; else pl_sides=$(echo $PIN_SIDES | awk '{print $2, $1}'); fi
                for pin in $pl_sides; do
                    pin_set "$pin" "r$r-pin-$pin"
                    traced probes "r$r-pin-$pin" "pin-$pin" writes --dir "$SSD/w" --side on --arm insert256 --round $r
                    pin_clear
                done
                r=$((r + 1))
            done ;;
        *) echo "no leg $leg" >&2; exit 1 ;;
    esac
done
echo "== $(date -u +%FT%TZ) every leg done"
