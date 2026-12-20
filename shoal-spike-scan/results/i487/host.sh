#!/bin/sh
# Item 487's in-process timing on one lab host (item 486's script, with an allocator and a trace):
# `what_an_index_step_costs` (shoal/tests/ordered_steps.rs), from one or more release test binaries built for znver1,
# each at each intent log size (SHOAL_ORDERED_LOG; `default` leaves the node's own) and, for a lab binary of
# `i487-lab`, each allocator (SHOAL_ORDERED_ALLOCATOR: `system` or `mimalloc`; a binary without the switch runs the
# system's whatever it is named), the binaries turned by round so two make ABBA. With TRACE=1 each run has
# `i487-kernel.bt` (in DIR) beside it on every cpu, its lines kept beside the run's output for `holds.py`. Each run is a fresh standalone node of two shards on
# DATA that writes one sensor's 50,000 days and reads them in pages of 4,096 entries three times resident and three
# times after a restart, its index's steps and runs printed. The host's tmdb node, the maintenance timers and the
# governor are held for the runs and put back on every way out, every change written to host-changes.txt;
# reef.service is never touched. Run on the host in a unit, from its directory of binaries:
#
#   sudo systemd-run --unit=i487 --collect -p User=$(id -un) -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
#       --setenv=DIR=/var/tmp/i487 --setenv=BINS="lab" --setenv=LOGS="262144 16384" --setenv=ALLOCS="system mimalloc" \
#       --setenv=TRACE=1 --setenv=NAME=parts sh /var/tmp/i487/host.sh
#
# BINS names files in DIR; DATA is a directory on the host's fast filesystem (/xfs on titan and hyperion, /optane on
# europa), emptied before each run and removed at the end.
set -u
DIR=${DIR:-/var/tmp/i487}
BINS=${BINS:-lab}
LOGS=${LOGS:-default}
ROUNDS=${ROUNDS:-1}
NAME=${NAME:-runs}
DATA=${DATA:-/xfs/i487}
ALLOCS=${ALLOCS:-system}
TRACE=${TRACE:-}
# every cpu the host has, for the trace's mask
CPUS=$(nproc --all)
MASK=$(( (1 << CPUS) - 1 ))
OUT=$DIR/out/$NAME
mkdir -p "$OUT"
host=$(hostname -s)
# a line in the host's record of what was changed on it
change() {
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $host: $1" >> "$OUT/host-changes.txt"
}
was=$(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor)
node=$(systemctl is-active shoal-tmdb)
# the governor, the timers and the node put back as they were found, the data removed
restore() {
    trap - EXIT INT TERM
    rm -rf "$DATA"
    sudo -n cpupower frequency-set -g "$was" > /dev/null 2>&1
    sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    if [ "$node" = active ]; then
        sudo -n systemctl start shoal-tmdb
    fi
    change "governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor); timers started; shoal-tmdb $(systemctl is-active shoal-tmdb); reef $(systemctl is-active reef 2>/dev/null || echo absent)"
}
for bin in $BINS; do
    [ -x "$DIR/$bin" ] || { echo "no binary $DIR/$bin"; exit 1; }
    echo "$bin $(sha256sum "$DIR/$bin" | cut -c1-16)" >> "$OUT/binaries.txt"
done
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
# no upgrade left running under the runs
while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
    sleep 10
done
sudo -n cpupower frequency-set -g performance > /dev/null
change "shoal-tmdb (was $node) and the timers stopped; governor $(cat /sys/devices/system/cpu/cpu1/cpufreq/scaling_governor) (was $was)"
round=1
while [ "$round" -le "$ROUNDS" ]; do
    # the binaries in their order on odd rounds and reversed on even ones
    order=$BINS
    if [ $((round % 2)) -eq 0 ]; then
        order=$(echo "$BINS" | tr ' ' '\n' | sed '1!G;h;$!d' | tr '\n' ' ')
    fi
    for bin in $order; do
        for alloc in $ALLOCS; do
            for log in $LOGS; do
                rm -rf "$DATA"; mkdir -p "$DATA"
                out="$OUT/r$round-$bin-$alloc-$log.txt"
                # the trace beside the run, every cpu, every line from 3 µs, started and attached before it
                btpid=
                if [ -n "$TRACE" ]; then
                    sudo -n bpftrace -q --no-warnings "$DIR/i487-kernel.bt" "$MASK" 900 3000 0 > "$OUT/r$round-$bin-$alloc-$log.bt.txt" 2>&1 &
                    btpid=$!
                    sleep 4
                fi
                if [ "$log" = default ]; then
                    SHOAL_ORDERED_ALLOCATOR=$alloc SHOAL_ORDERED_DIR=$DATA "$DIR/$bin" --ignored --nocapture --exact what_an_index_step_costs > "$out" 2>&1
                else
                    SHOAL_ORDERED_ALLOCATOR=$alloc SHOAL_ORDERED_DIR=$DATA SHOAL_ORDERED_LOG=$log "$DIR/$bin" --ignored --nocapture --exact what_an_index_step_costs > "$out" 2>&1
                fi
                code=$?
                # the trace stopped by its own pid, never by a pattern
                if [ -n "$btpid" ]; then
                    sudo -n kill -INT "$btpid" 2>/dev/null
                    wait "$btpid" 2>/dev/null
                fi
                echo "$(date -Is) round $round $bin $alloc $log exit $code" >> "$OUT/summary.txt"
            done
        done
    done
    round=$((round + 1))
done
