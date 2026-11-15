#!/bin/sh
# X41's first half on a lab host (docs/src/future-work/scans/spikes.md#x41-a-scan-answers-hop-between-shards-priced):
# `shoal-spike hop`, built for znver1 and copied to DIR, run with the host's tmdb node stopped and its governor at
# performance, both put back on every way out. The Zen1 hosts' SMT siblings are adjacent cpus (0-1, 2-3, 4-5, 6-7),
# so the host, the writer and the sink each take a core of their own.
#
#   scp target/lab/x41/znver1/release/shoal-spike titan:/var/tmp/x41/
#   ssh titan sh -s < shoal-spike/results/x41-host.sh > shoal-spike/results/x41/titan.md
set -u
DIR=${DIR:-/var/tmp/x41}
# what the run changes, as it found it
was=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
active=$(systemctl is-active shoal-tmdb 2>/dev/null || true)
# put back on every way out: the governor as it was and the node started again if it ran
restore() {
    sudo cpupower frequency-set -g "$was" > /dev/null
    if [ "$active" = active ]; then
        sudo systemctl start shoal-tmdb
    fi
    echo "restored: governor $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor), shoal-tmdb $(systemctl is-active shoal-tmdb 2>/dev/null || true)" >&2
}
trap restore EXIT
trap 'exit 143' INT TERM
if [ "$active" = active ]; then
    sudo systemctl stop shoal-tmdb
fi
sudo cpupower frequency-set -g performance > /dev/null
uname -r
lscpu | grep 'Model name'
"$DIR/shoal-spike" hop --host 2 --writer 4 --sink 6 --rounds 8 --bodies 256
