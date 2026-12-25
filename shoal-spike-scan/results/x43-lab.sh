#!/bin/sh
# X43's standalone legs on the lab (docs/src/future-work/scans/spikes.md#x43-latency-levels-priced): the device's
# leg, x43-device on each host's SSD and disk, and the link's leg, x43-link between the members and europa. Both are
# the lab branch's programs (branch x43-spike in target/lab/x43/wt, never merged), built for znver1. Run from the
# repository root on europa:
#
#   sh shoal-spike-scan/results/x43-lab.sh snapshot            # every host's state, before anything
#   sh shoal-spike-scan/results/x43-lab.sh build               # both programs, copied to every host
#   sh shoal-spike-scan/results/x43-lab.sh check               # the branch clean and built, every host ready
#   QUICK=1 LEG=device sh shoal-spike-scan/results/x43-lab.sh start   # one round, one-second arms: every arm runs
#   LEG=device sh shoal-spike-scan/results/x43-lab.sh start    # ROUNDS rounds on DEVICE_HOSTS, in a unit
#   LEG=device DEVICE_HOSTS=europa sh shoal-spike-scan/results/x43-lab.sh start   # europa's devices, in a quiet hour
#   PRIO_ONLY=1 CELLS="2000,1 5000,4" LEG=device sh shoal-spike-scan/results/x43-lab.sh start   # the priorities' pass
#   LEG=link sh shoal-spike-scan/results/x43-lab.sh start      # ROUNDS rounds of the link's arms
#   sh shoal-spike-scan/results/x43-lab.sh status | stop | fetch | verify
#
# **The device's leg.** On each of DEVICE_HOSTS, one device at a time, its SSD then its disk: x43-device, as root
# for its locked memory, on one shard's cpu, its three files written once under the device's mount and removed on
# every way out. A round is the whole grid of the device's kind, every second round in the reverse order:
#   - an SSD's: a WAL of 600 syncs a second (16 KiB each, X44's side A took 500 to 675 flushes a second under the
#     cell) beside every arm with a Standard stream; Standard at 100, 1,000 and 10,000 a second, each alone, beside
#     today's pace, beside Bulk unpaced and beside the gate at every hold of 0.5 to 20 ms and depth of 1 to 16; then
#     Bulk alone unpaced, at today's pace and under the gate. The round opens with the WAL alone for 100 s, past a
#     970 EVO's change of flush (Resolved #351), so every arm finds its drive loaded. Then Standard at 1,000 a second
#     with no WAL, alone, beside today's pace, beside Bulk unpaced and under the gate at every hold and depths of 1, 4
#     and 16: a 970 EVO's flushes hold its WAL near 300 syncs a second back to back, and its gate shut throughout.
#   - a disk's: no WAL, since every lab layout keeps the WAL on an SSD; Standard at 10, 40 and 100 a second, since
#     a disk serves 150 to 200 random reads a second, with the same Bulk arms, and Bulk unpaced and at today's pace
#     at `ioprio` idle under its `mq-deadline`.
# PRIO_ONLY=1 is the priorities' pass: each NVMe switched to `mq-deadline` for the pass and put back on every way
# out, its arms each rate alone, Bulk unpaced and at today's pace at `ioprio` idle, and each of CELLS (hold in µs,
# depth) at idle, chosen from the rounds before it; beside the WAL (`p<rate>`) and with none at 1,000 a second
# (`pn1000`), where a 970 EVO's gate can open.
#
# **The link's leg.** x43-link serve on titan and hyperion (a unit each, stopped on every way out), driven from
# europa: a Standard connection to titan at 2,000 requests a second, beside a Bulk stream from titan (one member)
# and then from titan and hyperion (two members, every member answering one client), under each mode: none, Bulk
# unpaced, F147's share of 25%, the gate at holds of 1, 5 and 20 ms, and `sch_fq`'s bands, each Bulk member's
# NIC switched from `fq_codel` to `fq` for that arm and put back after it; and Bulk alone at the share and under
# the gate. Each server's retransmitted segments are read before and after every arm. europa's port is 2.5 GbE, so two
# gigabit members never fill it: LINK_CLIENT=hyperion drives the same arms from hyperion's gigabit port, titan serving
# Standard and Bulk and europa Bulk at its own link's share (link-via-hyperion-r<N>.jsonl).
#
# The tmdb node, the maintenance timers and the governors are held for a run on every host it uses (the device
# leg's DEVICE_HOSTS, or all three for the link's) and put back on every way out; reef.service and /var/lib/reef are
# never touched. Every change is recorded in x43-host-changes.txt,
# which `verify` checks against the snapshot. Never edit this file while its unit runs: `start` runs a copy.

set -u

REPO=$(pwd)
LAB=${LAB:-$REPO/target/lab/x43}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/x43}
BIN=$LAB/znver1/release
SNAP=$LAB/snap
CHANGES=$OUT/x43-host-changes.txt
HOSTS="europa titan hyperion"
LEG=${LEG:-}
DEVICE_HOSTS=${DEVICE_HOSTS:-titan hyperion}
ROUNDS=${ROUNDS:-}
ROUND_FROM=${ROUND_FROM:-1}
CELLS=${CELLS:-}
PORT=21843
NIC=enp3s0
DRIVER_CPUS=12-14
# the link leg's client: europa, whose 2.5 GbE port two gigabit members never fill, or hyperion on a gigabit port,
# which titan's and europa's streams can fill together (LINK_CLIENT=hyperion: titan serves Standard and Bulk, europa
# Bulk at its own link's share), its driver on hyperion's cpus 6 and 7
LINK_CLIENT=${LINK_CLIENT:-europa}
LINK_CLIENT_CPUS=6,7
case $LINK_CLIENT in
    europa) LINK_OTHER=hyperion; LINK_VIA="" ;;
    hyperion) LINK_OTHER=europa; LINK_VIA="via-hyperion-" ;;
    *) echo "x43-lab: LINK_CLIENT=europa or LINK_CLIENT=hyperion" >&2; exit 1 ;;
esac
ARM_SECS=15
ARM_WARM=3
WAL_WARM=100
LINK_SECS=30
LINK_WARM=5
if [ -n "${QUICK:-}" ]; then
    ARM_SECS=1
    ARM_WARM=0.5
    WAL_WARM=10
    LINK_SECS=3
    LINK_WARM=1
fi

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it; europa is here
on() {
    host=$1; shift
    if [ "$host" = europa ]; then printf '%s\n' "$*" | sh -s; else printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s; fi
}

# copy a file to a host's x43 directory
put() {
    pt_host=$1; pt_file=$2
    if [ "$pt_host" = europa ]; then cp "$pt_file" "$HOME/x43/"; else scp -q "$pt_file" "$pt_host:x43/"; fi
}

# fetch a file from a host's x43 directory
get() {
    gt_host=$1; gt_file=$2; gt_to=$3
    if [ "$gt_host" = europa ]; then cp "$HOME/x43/$gt_file" "$gt_to"; else scp -q "$gt_host:x43/$gt_file" "$gt_to"; fi
}

# append a line to the record of what was changed on the hosts
changed() {
    mkdir -p "$(dirname "$CHANGES")"
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "x43-lab: $*" >&2
    exit 1
}

# a host's devices, one a line: kind, directory, whether it is a disk, the cpu its executor runs on, its block device
devices_of() {
    case $1 in
        europa) printf 'optane /optane/x43-device 0 9 nvme1n1\ndisk /hdd/x43-device 1 9 sda\n' ;;
        *) printf 'ssd /xfs/x43-device 0 2 nvme0n1\ndisk /hdd/x43-device 1 2 sda\n' ;;
    esac
}

# a host's NIC on the lab's link
nic_of() {
    case $1 in europa) echo br0 ;; *) echo $NIC ;; esac
}

# the NIC whose root qdisc holds what a host sends on the lab's link: europa's bridge queues nothing, its port does
fq_nic_of() {
    case $1 in europa) echo enp4s0 ;; *) echo $NIC ;; esac
}

# a Bulk member as x43-link names it: its address, and its own link's speed where it is not a gigabit
member_of() {
    case $1 in europa) echo "europa:$PORT@2500" ;; *) echo "$1:$PORT" ;; esac
}

# ---------------------------------------------------------------------------------------------
# a host's state, before and after

snapshot_host() {
    sn_host=$1; sn_label=$2
    sn_dir="$SNAP/$sn_host-$sn_label"
    mkdir -p "$sn_dir"
    on "$sn_host" "systemctl list-unit-files --state=enabled --no-legend --plain | awk '{print \$1}' | sort" > "$sn_dir/units-enabled.txt"
    on "$sn_host" "systemctl list-units --all --plain --no-legend 'shoal-*' 'x43-*' | awk '{print \$1, \$3}' | sort" > "$sn_dir/units.txt"
    on "$sn_host" "ls -d /xfs/x43-device /optane/x43-device /hdd/x43-device 2>/dev/null; true" > "$sn_dir/paths.txt"
    on "$sn_host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        for b in nvme0n1 nvme1n1 sda; do [ -e /sys/block/\$b/queue/scheduler ] && echo \$b \$(cat /sys/block/\$b/queue/scheduler); done; \
        tc qdisc show dev $(nic_of "$sn_host") | sed 's/ refcnt [0-9]*//'" > "$sn_dir/state.txt"
}

cmd_snapshot() {
    for h in $HOSTS; do
        snapshot_host "$h" before
        echo "snapshot $h -> $SNAP/$h-before"
    done
}

cmd_verify() {
    vf_status=0
    for h in $HOSTS; do
        snapshot_host "$h" after
        if diff -r "$SNAP/$h-before" "$SNAP/$h-after" > "$SNAP/$h.diff"; then
            echo "$h: identical to its snapshot"
        else
            echo "$h: differs from its snapshot:"; cat "$SNAP/$h.diff"; vf_status=1
        fi
    done
    return $vf_status
}

# ---------------------------------------------------------------------------------------------
# the hosts held for a run, and put back

# the hosts a run holds: the device leg's own, or all three for the link's, europa its client
HELD=""
hold() {
    if [ "$LEG" = device ]; then HELD=$DEVICE_HOSTS; else HELD=$HOSTS; fi
    for h in $HELD; do
        [ -s "$LAB/governor-$h" ] || on "$h" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" > "$LAB/governor-$h"
        on "$h" "sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
            while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do sleep 10; done; \
            sudo cpupower frequency-set -g performance > /dev/null"
        changed "$h: shoal-tmdb, e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped; governor performance (was $(cat "$LAB/governor-$h"))"
    done
}

restore() {
    for h in $HELD; do
        if [ -s "$LAB/governor-$h" ]; then
            rs_was=$(cat "$LAB/governor-$h")
            on "$h" "sudo cpupower frequency-set -g $rs_was > /dev/null"
        else
            rs_was="left as it is, since no hold recorded one"
        fi
        on "$h" "sudo systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer shoal-tmdb"
        changed "$h: governor $rs_was; e2scrub_all.timer, fstrim.timer, apt-daily.timer, apt-daily-upgrade.timer and shoal-tmdb started"
        rm -f "$LAB/governor-$h"
    done
}

# every device's mount has room for its files, and no host's own root is near full
roots_ok() {
    for h in $HOSTS; do
        for ro_dir in $(devices_of "$h" | awk '{print $2}'); do
            ro_mount=$(dirname "$ro_dir")
            ro_used=$(on "$h" "df --output=pcent $ro_mount | tail -n 1 | tr -dc '0-9'")
            [ "${ro_used:-100}" -lt 85 ] || die "$h's $ro_mount is ${ro_used}% full"
        done
        ro_used=$(on "$h" "df --output=pcent / | tail -n 1 | tr -dc '0-9'")
        [ "${ro_used:-100}" -lt 96 ] || die "$h's / is ${ro_used}% full"
    done
}

# ---------------------------------------------------------------------------------------------
# the programs

cmd_build() {
    [ -z "$(git -C "$LAB/wt" status --porcelain)" ] || die "$LAB/wt has uncommitted changes: commit them on x43-spike first"
    (cd "$LAB/wt" && CARGO_TARGET_DIR="$LAB/znver1" RUSTFLAGS="-C target-cpu=znver1" CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
        cargo build --release -p shoal-spike-scan --bin x43-device --bin x43-link) || die "the build failed"
    for h in $HOSTS; do
        on "$h" "mkdir -p \$HOME/x43"
        put "$h" "$BIN/x43-device"
        put "$h" "$BIN/x43-link"
    done
    git -C "$LAB/wt" rev-parse HEAD > "$LAB/built-commit"
    sha256sum "$BIN/x43-device" "$BIN/x43-link" > "$LAB/built-sha256"
    cat "$LAB/built-commit" "$LAB/built-sha256"
}

cmd_check() {
    [ -z "$(git -C "$LAB/wt" status --porcelain)" ] || die "$LAB/wt has uncommitted changes"
    [ "$(git -C "$LAB/wt" rev-parse HEAD)" = "$(cat "$LAB/built-commit" 2>/dev/null)" ] || die "the programs were not built at the branch's head: \`build\`"
    for h in $HOSTS; do
        for ck_bin in x43-device x43-link; do
            ck_want=$(grep " $BIN/$ck_bin\$" "$LAB/built-sha256" | cut -c1-64)
            ck_have=$(on "$h" "sha256sum \$HOME/x43/$ck_bin | cut -c1-64")
            [ "$ck_want" = "$ck_have" ] || die "$h's $ck_bin is not the build's"
        done
        on "$h" "! ss -ltn | grep -q ':$PORT '" || die "$h listens on $PORT already"
    done
    roots_ok
    echo "the branch at $(cat "$LAB/built-commit"), built and on every host"
}

# ---------------------------------------------------------------------------------------------
# the device's leg

# a kind's arms for a round, one a line: those beside a WAL after its warm-up, then those with none; every second
# round each part reversed and the parts swapped, so a WAL's arms always follow its warm-up
arms_of() {
    ar_kind=$1; ar_round=$2
    ar_time="secs=$ARM_SECS warm=$ARM_WARM"
    if [ "$ar_kind" = disk ]; then ar_rates="10 40 100"; ar_wal=""; else ar_rates="100 1000 10000"; ar_wal="wal=600 wal_bytes=16384"; fi
    ar_order=cat; [ $((ar_round % 2)) -eq 0 ] && ar_order=tac
    # the arms beside the WAL, on an SSD, or every Standard arm on a disk
    ar_first=$(
        for r in $ar_rates; do
            if [ -n "${PRIO_ONLY:-}" ]; then
                echo "tag=p$r-alone std=$r $ar_wal $ar_time"
                echo "tag=p$r-unpaced-idle std=$r $ar_wal bulk=unpaced bulk_prio=24576 $ar_time"
                echo "tag=p$r-pace-idle std=$r $ar_wal bulk=pace bulk_prio=24576 $ar_time"
                for cell in $CELLS; do
                    echo "tag=p$r-g${cell%,*}-d${cell#*,}-idle std=$r $ar_wal bulk=gate hold_us=${cell%,*} depth=${cell#*,} bulk_prio=24576 $ar_time"
                done
                continue
            fi
            echo "tag=s$r-alone std=$r $ar_wal $ar_time"
            echo "tag=s$r-pace std=$r $ar_wal bulk=pace $ar_time"
            echo "tag=s$r-unpaced std=$r $ar_wal bulk=unpaced $ar_time"
            for hold in 500 1000 2000 5000 10000 20000; do
                for depth in 1 2 4 8 16; do
                    echo "tag=s$r-g$hold-d$depth std=$r $ar_wal bulk=gate hold_us=$hold depth=$depth $ar_time"
                done
            done
            if [ "$ar_kind" = disk ]; then
                echo "tag=s$r-unpaced-idle std=$r bulk=unpaced bulk_prio=24576 $ar_time"
                echo "tag=s$r-pace-idle std=$r bulk=pace bulk_prio=24576 $ar_time"
            fi
        done | $ar_order
    )
    # an SSD's reads at 1,000 a second with no WAL beside them, where the gate can open between them, and Bulk alone
    ar_second=$(
        if [ -z "${PRIO_ONLY:-}" ]; then
            if [ "$ar_kind" != disk ]; then
                echo "tag=n1000-alone std=1000 $ar_time"
                echo "tag=n1000-pace std=1000 bulk=pace $ar_time"
                echo "tag=n1000-unpaced std=1000 bulk=unpaced $ar_time"
                for hold in 500 1000 2000 5000 10000 20000; do
                    for depth in 1 4 16; do
                        echo "tag=n1000-g$hold-d$depth std=1000 bulk=gate hold_us=$hold depth=$depth $ar_time"
                    done
                done
            fi
            echo "tag=bulk-unpaced bulk=unpaced $ar_time"
            echo "tag=bulk-pace bulk=pace $ar_time"
            echo "tag=bulk-gate bulk=gate hold_us=5000 depth=1 $ar_time"
        elif [ "$ar_kind" != disk ]; then
            # the priorities' pass with no WAL beside it too, where the gate can open on a 970 EVO
            echo "tag=pn1000-alone std=1000 $ar_time"
            echo "tag=pn1000-unpaced-idle std=1000 bulk=unpaced bulk_prio=24576 $ar_time"
            echo "tag=pn1000-pace-idle std=1000 bulk=pace bulk_prio=24576 $ar_time"
            for cell in $CELLS; do
                echo "tag=pn1000-g${cell%,*}-d${cell#*,}-idle std=1000 bulk=gate hold_us=${cell%,*} depth=${cell#*,} bulk_prio=24576 $ar_time"
            done
        fi | $ar_order
    )
    if [ $((ar_round % 2)) -eq 0 ] && [ -n "$ar_second" ]; then echo "$ar_second"; fi
    [ -n "$ar_wal" ] && echo "tag=warm-wal $ar_wal secs=$WAL_WARM warm=0"
    echo "$ar_first"
    if [ $((ar_round % 2)) -eq 1 ] && [ -n "$ar_second" ]; then echo "$ar_second"; fi
    return 0
}

# the NVMe of each device host switched to mq-deadline for the priorities' pass, recorded to be put back
SCHED_SET=""
sched_set() {
    for ss_host in $DEVICE_HOSTS; do
        ss_dev=$(devices_of "$ss_host" | awk '$1 != "disk" {print $5}')
        on "$ss_host" "echo mq-deadline | sudo tee /sys/block/$ss_dev/queue/scheduler > /dev/null" || die "$ss_host's $ss_dev took no mq-deadline"
        SCHED_SET="$SCHED_SET $ss_host"
        changed "$ss_host: $ss_dev's scheduler mq-deadline (was none)"
    done
}
sched_clean() {
    for sc_host in $SCHED_SET; do
        sc_dev=$(devices_of "$sc_host" | awk '$1 != "disk" {print $5}')
        on "$sc_host" "echo none | sudo tee /sys/block/$sc_dev/queue/scheduler > /dev/null"
        changed "$sc_host: $sc_dev's scheduler none"
    done
    SCHED_SET=""
}

# every device directory made for the run removed, on every way out
DIRS_MADE=""
dirs_clean() {
    for dc in $DIRS_MADE; do
        dc_host=${dc%%:*}; dc_dir=${dc#*:}
        # the device program gone before its files, so none is held open while they are removed
        on "$dc_host" "sudo pkill -x x43-device; while pgrep -x x43-device > /dev/null; do sleep 1; done; sudo rm -rf $dc_dir"
        changed "$dc_host: $dc_dir removed"
    done
    DIRS_MADE=""
}

# one host's devices, each round's grid in turn, each round's lines fetched as it ends
device_host() {
    dh_host=$1
    devices_of "$dh_host" | while read -r dh_kind dh_dir dh_rot dh_cpu dh_dev; do
        # the priorities' pass is the NVMe's alone: every disk round has its Bulk at idle already
        [ -n "${PRIO_ONLY:-}" ] && [ "$dh_rot" = 1 ] && continue
        dh_gib=16; [ "$dh_rot" = 1 ] && dh_gib=8
        dh_flags=""; [ "$dh_rot" = 1 ] && dh_flags="--rotational"
        dh_r=$ROUND_FROM
        while [ "$dh_r" -le "$ROUNDS" ]; do
            dh_name="$dh_host-$dh_kind-${PRIO_ONLY:+prio-}r$dh_r"
            arms_of "$dh_kind" "$dh_r" > "$LAB/run/$dh_name.arms"
            put "$dh_host" "$LAB/run/$dh_name.arms"
            echo "== $(date -u +%FT%TZ) $dh_name ($(grep -c . "$LAB/run/$dh_name.arms") arms)"
            on "$dh_host" "rm -f \$HOME/x43/$dh_name.jsonl; sudo \$HOME/x43/x43-device --dir $dh_dir --file-gib $dh_gib --cpu $dh_cpu \
                --device $dh_host-$dh_kind $dh_flags --arms \$HOME/x43/$dh_name.arms --out \$HOME/x43/$dh_name.jsonl 2> \$HOME/x43/$dh_name.log" \
                || die "$dh_name failed: $(on "$dh_host" "tail -n 3 \$HOME/x43/$dh_name.log")"
            mkdir -p "$OUT/device"
            get "$dh_host" "$dh_name.jsonl" "$OUT/device/${QUICK:+quick-}$dh_name.jsonl"
            dh_r=$((dh_r + 1))
        done
    done
}

run_device() {
    [ -n "$ROUNDS" ] || ROUNDS=2
    [ -n "${QUICK:-}" ] && ROUNDS=1
    if [ -n "${PRIO_ONLY:-}" ]; then
        [ -n "$CELLS" ] || die "PRIO_ONLY=1 takes CELLS, each hold in µs and depth as hold,depth"
        sched_set
    fi
    # each device's directory made for the run, owned by root, recorded to be removed
    for h in $DEVICE_HOSTS; do
        for dr_dir in $(devices_of "$h" | awk '{print $2}'); do
            on "$h" "[ ! -e $dr_dir ]" || die "$h has $dr_dir already"
            on "$h" "sudo install -d -m 0755 $dr_dir" || die "$dr_dir could not be made on $h"
            DIRS_MADE="$DIRS_MADE $h:$dr_dir"
            changed "$h: $dr_dir made for X43's device leg"
        done
    done
    # every host's devices at once, each host's in turn
    rd_pids=""
    for h in $DEVICE_HOSTS; do
        device_host "$h" &
        rd_pids="$rd_pids $!"
    done
    rd_status=0
    for rd_pid in $rd_pids; do wait "$rd_pid" || rd_status=1; done
    [ $rd_status -eq 0 ] || die "a host's device leg failed"
}

# ---------------------------------------------------------------------------------------------
# the link's leg

# the servers started on the members, each a unit of its own, recorded to be stopped
SERVERS=""
servers_start() {
    for sv_host in titan $LINK_OTHER; do
        on "$sv_host" "sudo systemd-run --unit=x43-link --collect -p User=\$(id -un) \$HOME/x43/x43-link serve --port $PORT" > /dev/null \
            || die "$sv_host's server did not start"
        SERVERS="$SERVERS $sv_host"
        changed "$sv_host: x43-link serve started as the unit x43-link"
    done
    sleep 1
}
servers_stop() {
    for st_host in $SERVERS; do
        on "$st_host" "sudo systemctl stop x43-link"
        changed "$st_host: the unit x43-link stopped"
    done
    SERVERS=""
}

# a Bulk member's NIC under fq for an arm, and back to its default qdisc after it
FQ_SET=""
fq_set() {
    for fs_host in $1; do
        fs_nic=$(fq_nic_of "$fs_host")
        on "$fs_host" "sudo tc qdisc replace dev $fs_nic root fq" || die "$fs_host's $fs_nic took no fq"
        FQ_SET="$FQ_SET $fs_host"
        changed "$fs_host: $fs_nic's root qdisc fq"
    done
}
fq_clean() {
    for fc_host in $FQ_SET; do
        fc_nic=$(fq_nic_of "$fc_host")
        on "$fc_host" "sudo tc qdisc del dev $fc_nic root"
        changed "$fc_host: $fc_nic's root qdisc back to the default"
    done
    FQ_SET=""
}

# each server's retransmitted segments so far
retrans() {
    for rt_host in titan $LINK_OTHER; do
        printf '%s=%s ' "$rt_host" "$(on "$rt_host" "nstat -az TcpRetransSegs | awk '/TcpRetransSegs/ {print \$2}'")"
    done
}

# a round's link arms, one a line: tag, the Bulk members, mode, hold, rate; every second round reversed
link_arms_of() {
    {
        for lk_members in titan titan,$LINK_OTHER; do
            lk_n=1; [ "$lk_members" = titan ] || lk_n=2
            echo "m$lk_n-alone - unpaced 0 2000"
            echo "m$lk_n-unpaced $lk_members unpaced 0 2000"
            echo "m$lk_n-share $lk_members share 0 2000"
            for lk_hold in 1000 5000 20000; do echo "m$lk_n-gate$lk_hold $lk_members gate $lk_hold 2000"; done
            echo "m$lk_n-fq $lk_members fq 0 2000"
        done
        echo "bulk-share titan share 0 0"
        echo "bulk-gate titan gate 5000 0"
    } | if [ $(($1 % 2)) -eq 0 ]; then tac; else cat; fi
}

run_link() {
    [ -n "$ROUNDS" ] || ROUNDS=4
    [ -n "${QUICK:-}" ] && ROUNDS=1
    servers_start
    mkdir -p "$OUT/link"
    rl_r=$ROUND_FROM
    while [ "$rl_r" -le "$ROUNDS" ]; do
        rl_out="$OUT/link/${QUICK:+quick-}link-${LINK_VIA}r$rl_r.jsonl"
        rl_retrans="$OUT/link/${QUICK:+quick-}retrans-${LINK_VIA}r$rl_r.txt"
        rm -f "$rl_out" "$rl_retrans"
        # the round's arms read from a file, never a pipe, so the loop runs in this shell: an arm's fq is in FQ_SET
        # for the trap, and a failed arm ends the run
        link_arms_of "$rl_r" > "$LAB/run/link-${LINK_VIA}r$rl_r.arms"
        while read -r la_tag la_members la_mode la_hold la_rate; do
            echo "== $(date -u +%FT%TZ) link r$rl_r $la_tag"
            la_bulk=""
            if [ "$la_members" != - ]; then
                for la_member in $(echo "$la_members" | tr ',' ' '); do
                    la_bulk="${la_bulk:+$la_bulk,}$(member_of "$la_member")"
                done
            fi
            [ "$la_mode" = fq ] && [ "$la_members" != - ] && fq_set "$(echo "$la_members" | tr ',' ' ')"
            la_before=$(retrans)
            if [ "$LINK_CLIENT" = europa ]; then
                taskset -c $DRIVER_CPUS "$BIN/x43-link" drive --std "titan:$PORT" --bulk "$la_bulk" --mode "$la_mode" \
                    --hold-us "$la_hold" --share 0.25 --link-mbit 1000 --rate "$la_rate" --secs "$LINK_SECS" --warm "$LINK_WARM" \
                    --tag "$la_tag" --out "$rl_out" < /dev/null > /dev/null || die "the link arm $la_tag failed"
            else
                # driven from the client's own cpus, its line fetched and appended here
                on "$LINK_CLIENT" "rm -f \$HOME/x43/link-arm.jsonl; taskset -c $LINK_CLIENT_CPUS \$HOME/x43/x43-link drive \
                    --std titan:$PORT --bulk '$la_bulk' --mode $la_mode --hold-us $la_hold --share 0.25 --link-mbit 1000 \
                    --rate $la_rate --secs $LINK_SECS --warm $LINK_WARM --tag $la_tag --out \$HOME/x43/link-arm.jsonl \
                    < /dev/null > /dev/null" || die "the link arm $la_tag failed"
                on "$LINK_CLIENT" "cat \$HOME/x43/link-arm.jsonl && rm -f \$HOME/x43/link-arm.jsonl" >> "$rl_out" \
                    || die "the link arm $la_tag's line was not fetched"
            fi
            echo "$la_tag before $la_before after $(retrans)" >> "$rl_retrans"
            fq_clean
        done < "$LAB/run/link-${LINK_VIA}r$rl_r.arms"
        rl_r=$((rl_r + 1))
    done
}

# ---------------------------------------------------------------------------------------------
# the run, in a unit

cmd_run() {
    case $LEG in device|link) ;; *) die "LEG=device or LEG=link" ;; esac
    cmd_check > /dev/null
    mkdir -p "$LAB/run"
    hold
    trap 'dirs_clean; sched_clean; fq_clean; servers_stop; restore' EXIT
    trap 'exit 143' INT TERM
    echo "== $(date -u +%FT%TZ) X43's $LEG leg at $(cat "$LAB/built-commit")"
    "run_$LEG"
    echo "== $(date -u +%FT%TZ) done"
}

cmd_start() {
    case $LEG in device|link) ;; *) die "LEG=device or LEG=link" ;; esac
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/x43-lab.sh"
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306), with a user unit's open
    # files raised past its soft 1024
    sudo systemd-run --unit=x43-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=LEG="$LEG" --setenv=DEVICE_HOSTS="$DEVICE_HOSTS" \
        --setenv=ROUNDS="$ROUNDS" --setenv=ROUND_FROM="$ROUND_FROM" --setenv=QUICK="${QUICK:-}" \
        --setenv=PRIO_ONLY="${PRIO_ONLY:-}" --setenv=CELLS="$CELLS" --setenv=LINK_CLIENT="$LINK_CLIENT" \
        sh -c "exec sh $LAB/run/x43-lab.sh run >> $LAB/run/x43.log 2>&1"
    echo "started x43-lab; tail -f $LAB/run/x43.log"
}

cmd_stop() {
    st_main=$(systemctl show x43-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "x43-lab is not running"
    # the script, so its trap puts the hosts back once what it waits on exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do kill -TERM "$st_child" 2>/dev/null; done
    for h in $HOSTS; do on "$h" "sudo pkill -x x43-device; true"; done
    st_tries=0
    while [ "$(systemctl show x43-lab -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "x43-lab is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/x43.log"
}

cmd_status() {
    systemctl show x43-lab -p ActiveState --value
    grep '^== ' "$LAB/run/x43.log" 2>/dev/null | tail -n 5
}

# the run's log and arms beside its lines, which every round already wrote to OUT
cmd_fetch() {
    mkdir -p "$OUT/run"
    cp "$LAB/run/x43.log" "$LAB/built-commit" "$LAB/built-sha256" "$OUT/run/" 2>/dev/null
    cp "$LAB"/run/*.arms "$OUT/run/" 2>/dev/null
    ls "$OUT"/device "$OUT"/link 2>/dev/null | grep -c jsonl
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    verify) cmd_verify ;;
    build) cmd_build ;;
    check) cmd_check ;;
    run) cmd_run ;;
    start) cmd_start ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    *) die "snapshot | build | check | run | start | status | stop | fetch | verify" ;;
esac
