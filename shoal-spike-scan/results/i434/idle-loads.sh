#!/bin/sh
# Item 434: the probes beside one kind of load at a time on an otherwise idle europa, to find which part of X21's load
# brings the memory-wide stalls. Each load runs SECS seconds with a memory probe on each CCD (cpus 20 and 9) and a
# register probe (cpu 10) beside it; the tmdb node's cpus (0-7, 16, 23) and the probes' are left alone:
#
#   none     nothing
#   cpu      busy loops on six cpus
#   membw    four dd streams of /dev/zero through 16 MiB buffers
#   io       fio's direct 128 KiB writes, eight in flight, on the Optane
#   allcpu   a busy loop on every other cpu
#   mixed    busy loops on eight cpus, the dd streams, fio's writes and fio's synced 4 KiB writes together
#
#     gcc -O2 -o <dir>/probe shoal-spike-scan/results/i434/probe.c && sh shoal-spike-scan/results/i434/idle-loads.sh <dir>
#
# The gaps go to <dir>/idle-loads/<load>-<probe>, and a line a probe is printed. fio's file is under
# /optane/i434-scratch, removed on every way out with every load and probe stopped.
set -u
S=$1
SECS=${SECS:-20}
LOADS=${LOADS:-none cpu membw io allcpu mixed}
OUT=$S/idle-loads
FIO_DIR=/optane/i434-scratch
OTHERS="8 11 12 13 14 15 17 18 19 21 22 24 26 27 28 29 30 31"
LOADERS=
# every load and probe stopped, fio's file removed
cleanup() {
    pkill -f "$S/[p]robe " 2> /dev/null
    pkill -f "fio --name=w" 2> /dev/null
    for pid in $LOADERS; do kill "$pid" 2> /dev/null; done
    rm -rf "$FIO_DIR"
}
trap cleanup EXIT
mkdir -p "$OUT" "$FIO_DIR"
for load in $LOADS; do
    LOADERS=
    case $load in
        none) ;;
        cpu)
            for cpu in 12 13 14 15 24 25; do taskset -c $cpu sh -c 'while :; do :; done' & LOADERS="$LOADERS $!"; done ;;
        membw)
            for cpu in 12 13 14 15; do taskset -c $cpu dd if=/dev/zero of=/dev/null bs=16M status=none & LOADERS="$LOADERS $!"; done ;;
        io)
            taskset -c 14 fio --name=w --directory="$FIO_DIR" --rw=write --bs=128k --iodepth=8 --ioengine=io_uring \
                --direct=1 --size=4g --time_based --runtime=$((SECS + 5)) --output=/dev/null & LOADERS="$LOADERS $!" ;;
        allcpu)
            for cpu in $OTHERS; do taskset -c $cpu sh -c 'while :; do :; done' & LOADERS="$LOADERS $!"; done ;;
        mixed)
            for cpu in 17 18 19 21 22 24 26 27; do taskset -c $cpu sh -c 'while :; do :; done' & LOADERS="$LOADERS $!"; done
            for cpu in 12 13 28 29; do taskset -c $cpu dd if=/dev/zero of=/dev/null bs=16M status=none & LOADERS="$LOADERS $!"; done
            taskset -c 14 fio --name=w --directory="$FIO_DIR" --rw=write --bs=128k --iodepth=8 --ioengine=io_uring \
                --direct=1 --size=4g --time_based --runtime=$((SECS + 5)) --output=/dev/null & LOADERS="$LOADERS $!"
            taskset -c 15 fio --name=w --directory="$FIO_DIR" --rw=randwrite --bs=4k --iodepth=1 --fdatasync=1 \
                --ioengine=psync --size=1g --time_based --runtime=$((SECS + 5)) --output=/dev/null & LOADERS="$LOADERS $!" ;;
        *) echo "no load $load" >&2; exit 1 ;;
    esac
    # the load under way, then the probes beside it for its seconds
    sleep 2
    "$S/probe" 20 mem 20000 "$OUT/$load-mem20" & p1=$!
    "$S/probe" 9 mem 20000 "$OUT/$load-mem9" & p2=$!
    "$S/probe" 10 alu 20000 "$OUT/$load-alu10" & p3=$!
    sleep "$SECS"
    kill -INT $p1 $p2 $p3
    wait $p1 $p2 $p3
    for pid in $LOADERS; do kill "$pid" 2> /dev/null; done
    pkill -f "fio --name=w" 2> /dev/null
    sleep 3
    # each probe's gaps past 20, 50 and 100 µs, and its longest
    for probe in mem20 mem9 alu10; do
        awk -v kind=$load -v who=$probe '/^P/ {secs=($5-$4)/1e9} /^G/ {n++; d=$3-$2; if (d>50000) a++; if (d>100000) b++; if (d>m) m=d}
            END {printf "%-6s %-6s %5.1f s: past 20 us %4d, past 50 us %4d, past 100 us %3d, longest %4d us\n", kind, who, secs, n, a, b, m/1000}' "$OUT/$load-$probe"
    done
done
