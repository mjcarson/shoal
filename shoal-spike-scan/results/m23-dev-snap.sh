#!/bin/sh
# X44 on the lab: a host's drives at one moment of a round, for its start, its capture and its end, so a report
# reads what each side's setting did to them (x44-report.py). It prints, after a line `@ <unix seconds> <host>
# <label>`:
#
#   disk <the /proc/diskstats line>   every whole NVMe, device-mapper device and null_blk device
#   irq <controller> <count>          each NVMe controller's interrupts, every queue and cpu summed
#   poll <device> <0|1>               each of those devices' queue/io_poll
#   queues <disk> <type>=<n> ...      each NVMe drive's hardware queues by type, from debugfs through sudo
#   nic <irq> <cpus> <effective cpu>  each NIC interrupt's cpus, which a boot chooses afresh
#   null_used <bytes>                 what the null device a WAL is on holds, where it is mounted
#
# It reads /proc and /sys alone, writes to stdout only, and changes nothing:
#
#   ssh titan sh -s -- start < shoal-spike-scan/results/m23-dev-snap.sh >> devices.txt
set -u
label=${1:-now}
echo "@ $(date +%s.%N) $(hostname) $label"
# every whole NVMe, device-mapper and null_blk device, never a partition
grep -E " (nvme[0-9]+n[0-9]+|dm-[0-9]+|nullb[0-9]+) " /proc/diskstats | sed 's/^ */disk /'
# a queue's line is its number, a count a cpu, then its chip, its kind and its name, nvme<c>q<q>
awk '$NF ~ /^nvme[0-9]+q[0-9]+$/ {
    sum = 0
    for (i = 2; i <= NF; i++) { if ($i !~ /^[0-9]+$/) break; sum += $i }
    name = $NF; sub(/q[0-9]+$/, "", name); total[name] += sum
} END { for (name in total) print "irq", name, total[name] }' /proc/interrupts
for dev in /sys/block/nvme*n* /sys/block/dm-* /sys/block/nullb*; do
    [ -r "$dev/queue/io_poll" ] || continue
    echo "poll $(basename "$dev") $(cat "$dev/queue/io_poll")"
done
for dev in /sys/block/nvme*n*; do
    [ -e "$dev" ] || continue
    disk=$(basename "$dev")
    echo "queues $disk $(sudo -n sh -c "cat /sys/kernel/debug/block/$disk/hctx*/type" 2>/dev/null | sort | uniq -c | awk '{ printf "%s=%s ", $2, $1 }')"
done
# every NIC interrupt's cpus, which a boot chooses afresh: a shard's cpu or not (item 353)
for irq in $(grep -E " (enp|eno|eth)[^ ]*$" /proc/interrupts | cut -d: -f1 | tr -d " "); do
    echo "nic $irq $(cat /proc/irq/$irq/smp_affinity_list) $(cat /proc/irq/$irq/effective_affinity_list)"
done
# the null device's use, where X44 mounted one
df -B1 --output=used,target 2>/dev/null | awk '$2 == "/var/tmp/shoal-m23-wal" { print "null_used", $1 }'
