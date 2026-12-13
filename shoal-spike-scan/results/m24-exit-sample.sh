#!/bin/sh
# M24's exit on the lab: every second, a host's cpus, its TCP counters, its NIC's bytes, its whole
# NVMe's counters and every thread of the exit's node, and every fifth second each connection of
# the node's port with its kernel state, so a scan's seconds can be read beside what the link and
# the node were doing (m24-exit-report.py). It reads /proc and /sys alone but for `ss` and `nstat`,
# writes to stdout only, and runs until its deadline, or until its output closes:
#
#   ssh titan taskset -c 7 sh -s -- <deadline, unix seconds> <port> <nic> < m24-exit-sample.sh > titan.log &
#
# Each sample is a line `@ <unix seconds>`, then sections each opened by a line `# <name>`:
#
# - `# stat`: /proc/stat's line of every cpu, in USER_HZ ticks
# - `# nic`: the NIC's received and sent bytes and packets
# - `# disk`: /proc/diskstats' line of every whole NVMe (never an LV: only the device counts flushes)
# - `# nstat`: the host's Tcp and TcpExt counters, absolute
# - `# threads <pid|none>`: one line a thread of the node, `<tid> <cpu> <utime> <stime> <comm>`
# - `# sched`: one line a thread of the node, `<tid> <on cpu ns> <waiting to run ns> <timeslices>`,
#   its /proc schedstat, so a thread kept off its cpu by another is seen (item 391)
# - `# rss`: the node's resident set in KiB, its /proc status's `VmRSS`, so the room a node keeps is
#   read beside its budget (O202)
# - `# ss`, every fifth sample: the port's established connections, two lines each
set -u
deadline=$1
port=$2
nic=$3
pid=""
count=0
while [ "$(date +%s)" -lt "$deadline" ]; do
    # the time first, as nanoseconds since the epoch, which GNU's and uutils' `date` both print
    echo "@ $(date +%s.%N)" || exit 0
    echo "# stat"
    grep -E "^cpu[0-9]+ " /proc/stat
    echo "# nic"
    echo "$(cat /sys/class/net/"$nic"/statistics/rx_bytes) $(cat /sys/class/net/"$nic"/statistics/tx_bytes) \
$(cat /sys/class/net/"$nic"/statistics/rx_packets) $(cat /sys/class/net/"$nic"/statistics/tx_packets)"
    echo "# disk"
    grep -E " nvme[0-9]+n[0-9]+ " /proc/diskstats
    echo "# nstat"
    nstat -asz 2>/dev/null | grep -E '^(Tcp|TcpExt)' || true
    # the node, found once and again only when it has gone, as it has after every restart; the
    # bracket keeps the pattern from matching this script's own command line
    if [ -z "$pid" ] || [ ! -d "/proc/$pid" ]; then
        pid=$(pgrep -f "[m]24-node --conf" | head -n 1)
    fi
    echo "# threads ${pid:-none}"
    if [ -n "$pid" ]; then
        for task in /proc/"$pid"/task/*; do
            # a thread that ended between the listing and the read is skipped
            read -r stat < "$task/stat" 2>/dev/null || continue
            # the name is between the first `(` and the last `)`, and may hold spaces
            comm=${stat#*(}
            comm=${comm%)*}
            # after the name: utime is the twelfth field, stime the thirteenth, the cpu the 37th
            rest=${stat##*) }
            # shellcheck disable=SC2086
            set -- $rest
            echo "${task##*/} ${37} ${12} ${13} $comm"
        done
        echo "# sched"
        for task in /proc/"$pid"/task/*; do
            read -r sched < "$task/schedstat" 2>/dev/null || continue
            echo "${task##*/} $sched"
        done
        # the node's resident set, which its budget is judged on (O202); none if it ended meanwhile
        echo "# rss"
        awk '/^VmRSS:/ { print $2 }' /proc/"$pid"/status 2>/dev/null || true
    fi
    # every connection of the node's port, either end, less often: it is the long section
    if [ $((count % 5)) -eq 0 ]; then
        echo "# ss"
        ss -tinmH state established "( sport = :$port or dport = :$port )" || exit 0
    fi
    count=$((count + 1))
    sleep 1
done
