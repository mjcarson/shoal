#!/bin/sh
# Item 465's reproducer, outside Shoal: O_DIRECT reads polled through io_uring's IOPOLL ring, of files on
# XFS on a dm-linear volume over an NVMe drive booted with poll queues, on each kernel it boots
# (docs/src/appendix/resolved/polled-reads-through-device-mapper.md, and README.md beside this file).
# Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh snapshot        # every host's state, before anything
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh hold            # tmdb's node disabled, timers stopped
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh prepare         # the volume, its XFS and fio's files
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh boot 7.0.0-34   # that kernel, at nvme.poll_queues=4
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh run 1800        # the load until an oops or 30 minutes
#   CONTEND=1 sh shoal-spike-scan/results/x44/kernel/i465-repro.sh run 3600   # with a busy loop on every cpu
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh status          # each host's kernel, polling and units
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh restore         # everything above undone
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh verify          # the hosts against their snapshot
#   sh shoal-spike-scan/results/x44/kernel/i465-repro.sh job             # the fio job, as a run writes it
#
# HOSTS (default "titan hyperion") names the Zen1 hosts it works on, every verb on each at once. The load
# runs on a volume of its own, `ubuntu-vg/i465`, carved from the free space beside /xfs on the same drive
# partition, so it is the same dm-linear mapping X44 oopsed through; /xfs, /xfs2 and / are never touched.
# Every host change is appended to $OUT/host-changes.txt, every run's verdict to $OUT/runs.txt.
#
# A run ends at the first kernel report or at its length. On 7.0.0-34 the load oopsed both hosts within a
# second (2026-12-10), and the fio thread the oops killed held an RCU read lock, so each host stalled until it
# was powered off and on, its logins with it. So a run arms the kernel to panic on an RCU stall, a hung task or
# a lockup, never on the oops itself (PANIC=1, the default): the oops reaches the journal first, then the stall
# a minute later panics the host and `kernel.panic` boots it again, and the run reads that boot's kernel log
# and says what the kernel reported (OOPS, RCU-STALL, HUNG-TASK, LOCKUP) and how long after the load began.
# kdump is not used: the hosts reserve its memory but have USE_KDUMP=0. After a report without a panic
# (PANIC=0) the host must be booted again before another run, so `run` refuses a boot whose kernel log
# already holds a report. JOBS and FIO_CPUS (default 8 on 0-7) set how many rings poll, and on which cpus;
# BSSPLIT sets the job's read and write sizes (`BSSPLIT=4k/40:64k/30:128k/30` keeps every one within the
# drive's 128 KiB request cap, so no polled bio is ever split). RAW=1 reads the volume itself, read only, through
# the block device's own direct I/O (block/fops.c) rather than XFS's (iomap), the XFS on it left mounted.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/i465}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/x44/kernel/repro}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
SNAP=$LAB/snap
CHANGES=$OUT/host-changes.txt
HOSTS=${HOSTS:-"titan hyperion"}
# the volume group beside /xfs, the volume carved for the load, and where it is mounted
VG=ubuntu-vg
LV=i465
LV_SIZE=${LV_SIZE:-20G}
MNT=/mnt/i465
# the GRUB drop-in that pins a boot's kernel and gives the drive its poll queues
GRUB_DROPIN=/etc/default/grub.d/99-shoal-i465.cfg
POLL_QUEUES=${POLL_QUEUES:-4}
# where a run keeps its job, its probes and their output on a host
HOST_DIR=/var/tmp/i465
# the timers m23-lab.sh's hold stops, started again by every boot since they are enabled
TIMERS="e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer"
# what counts as the kernel reporting a fault, and as a warning beside one
REPORT_RE='BUG:|Oops|general protection fault|kernel BUG|detected stall|blocked for more than|soft lockup|hard LOCKUP'
WARN_RE='WARNING:'
CONTEND=${CONTEND:-}
# how many rings poll, one a cpu, and on which cpus
JOBS=${JOBS:-8}
FIO_CPUS=${FIO_CPUS:-0-7}
# reads of the raw volume rather than XFS's files (RAW=1), read only
RAW=${RAW:-}
# the read and write sizes, most past the drive's 128 KiB request cap and each still one polled bio
BSSPLIT=${BSSPLIT:-4k/10:64k/10:128k/10:256k/20:512k/20:1m/30}
# a hang made a panic and the panic a boot, ten seconds on; an oops is left to reach the journal first
PANIC=${PANIC:-1}
PANIC_SYSCTLS="kernel.panic_on_oops=0 kernel.panic_on_rcu_stall=1 kernel.softlockup_panic=1 kernel.hardlockup_panic=1 kernel.hung_task_panic=1 kernel.panic=10"
# how long a host may stay unreachable, through a stall, its panic and its boot, before a run gives up on it
GONE_SECS=${GONE_SECS:-1500}

mkdir -p "$LAB" "$SNAP" "$OUT"

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it
on() {
    on_host=$1; shift
    printf '%s\n' "$*" | ssh -o BatchMode=yes -o ConnectTimeout=10 "$on_host" sh -s
}

# run a short script on a host, given a minute: a host whose drive has stopped can take a login and never run it
on_brief() {
    ob_host=$1; shift
    printf '%s\n' "$*" | timeout 60 ssh -o BatchMode=yes -o ConnectTimeout=10 "$ob_host" sh -s
}

# append a line to the record of what was changed on the hosts
changed() {
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "i465-repro: $*" >&2
    exit 1
}

# run a function on every host at once, its output prefixed by the host's name, failing if any one failed
each_host() {
    eh_fn=$1; shift
    eh_pids=""
    for eh_h in $HOSTS; do
        rm -f "$LAB/status-$eh_fn-$eh_h"
        ( "$eh_fn" "$eh_h" "$@" 2>&1 | sed "s/^/$eh_h: /"; exit "$(cat "$LAB/status-$eh_fn-$eh_h" 2>/dev/null || echo 1)" ) &
        eh_pids="$eh_pids $!"
    done
    eh_failed=0
    for eh_pid in $eh_pids; do wait "$eh_pid" || eh_failed=1; done
    return $eh_failed
}

# record a host function's exit status where each_host reads it, since a pipe loses it
done_with() {
    echo "$2" > "$LAB/status-$1-$3"
}

# ---------------------------------------------------------------------------------------------
# the fio job and the probe

# the load: as glommio's poll ring read Shoal's archives, O_DIRECT through IORING_SETUP_IOPOLL with registered
# buffers and files, 16 in flight a ring, most reads past the drive's 128 KiB request cap yet each one bio,
# and a tenth writes on the same ring as merges' were; a ring a cpu, each pinned
fio_job() {
    # the files on XFS, read and written; or the volume itself, only read
    if [ -n "$RAW" ]; then
        fj_what="filename=/dev/mapper/$(echo $VG | sed 's/-/--/g')-$LV
rw=randread"
    else
        fj_what="directory=$MNT
size=2g
rw=randrw
rwmixread=90"
    fi
    cat <<EOF
; Item 465's reproducer (shoal-spike-scan/results/x44/kernel/i465-repro.sh)
[global]
ioengine=io_uring
hipri=1
fixedbufs=1
registerfiles=1
direct=1
$fj_what
bssplit=$BSSPLIT
iodepth=16
numjobs=$JOBS
cpus_allowed=$FIO_CPUS
cpus_allowed_policy=split
norandommap=1
randrepeat=0
time_based=1
runtime=$1
group_reporting=1

[i465]
EOF
}

# the probe: how often device-mapper's deferred work runs, which submits again a polled bio that ended
# BLK_STS_AGAIN (dm_handle_requeue): dm_wq_work for a bio device-mapper did not split itself, as dm-linear's
# never are, and dm_wq_requeue_work for one it did. The first three of each are printed as they happen, in
# milliseconds since boot as dmesg counts, since bpftrace writes each line through at once and an oops follows
# within a second; the counts every ten seconds
bpf_probe() {
    cat <<'EOF'
kprobe:dm_wq_work { @deferred++; if (@deferred <= 3) { printf("dm_wq_work %d at %lld ms\n", @deferred, nsecs / 1000000); } }
kprobe:dm_wq_requeue_work { @requeued++; if (@requeued <= 3) { printf("dm_wq_requeue_work %d at %lld ms\n", @requeued, nsecs / 1000000); } }
interval:s:10 { time("%H:%M:%S\n"); printf("@deferred: %d\n@requeued: %d\n", @deferred, @requeued); }
EOF
}

# the contention a run may add: a busy loop pinned to every cpu, so a polling thread can be preempted
contend_script() {
    cat <<'EOF'
for c in 0 1 2 3 4 5 6 7; do taskset -c $c sh -c 'while :; do :; done' & done
wait
EOF
}

# the kinds of fault a kernel log reports, in the order each first appears, joined by +
classify() {
    awk '
        /BUG: kernel NULL pointer|Oops:|general protection fault|kernel BUG at/ { k = "OOPS" }
        /detected stall/ { k = "RCU-STALL" }
        /blocked for more than/ { k = "HUNG-TASK" }
        /soft lockup|hard LOCKUP/ { k = "LOCKUP" }
        k != "" && !(k in seen) { seen[k] = 1; out = out (out == "" ? "" : "+") k }
        { k = "" }
        END { print (out == "" ? "NONE" : out) }' "$1"
}

# the seconds since boot of the first fault a log reports, as dmesg or `journalctl -o short-monotonic` writes it
first_fault_at() {
    grep -a -m 1 -E "$REPORT_RE" "$1" | sed -n 's/^\[ *\([0-9.]*\)\].*/\1/p'
}

# ---------------------------------------------------------------------------------------------
# a host's state, before and after

# what a host is before the run, and what verify holds it to after
snapshot_host() {
    sn_host=$1; sn_label=$2
    sn_dir="$SNAP/$sn_host-$sn_label"
    mkdir -p "$sn_dir"
    on "$sn_host" "ls /etc/default/grub.d | sort; sudo -n grep -E '^ *set default=' /boot/grub/grub.cfg | grep -v next_entry | head -n 1; \
        dpkg-query -W -f '\${Package} \${db:Status-Abbrev}\n' 'linux-image-*' 'linux-modules-*' | awk '\$2 ~ /^ii/ { print \$1 }' | sort" > "$sn_dir/boot.txt"
    on "$sn_host" "systemctl is-enabled shoal-tmdb; systemctl is-active shoal-tmdb; systemctl is-active $TIMERS; \
        sudo -n lvs --noheadings -o lv_name,lv_size $VG | sort; findmnt -n -o SOURCE,TARGET $MNT; ls -d $MNT $HOST_DIR 2>/dev/null; true" > "$sn_dir/state.txt"
}

cmd_snapshot() {
    for h in $HOSTS; do
        snapshot_host "$h" before
        # the kernel it ran at the start, kept apart since a restored host boots its own default
        on "$h" "uname -r; cat /proc/cmdline; df --output=pcent / /boot | tail -n 2 | tr -d ' %' | tr '\n' ' '; echo" > "$SNAP/$h-kernel.txt"
        echo "snapshot $h -> $SNAP/$h-before ($(head -n 1 "$SNAP/$h-kernel.txt"))"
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
# the hosts held, prepared and put back

# a host's maintenance timers stopped and any run of apt they started waited out, after every boot too
stop_timers() {
    on "$1" "sudo -n systemctl stop $TIMERS; \
        while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do sleep 10; done"
}

# a host held: its tmdb node disabled, since a polled boot would start it polling /xfs, and its timers stopped
hold_host() {
    hh_host=$1
    on "$hh_host" "sudo -n systemctl disable --now shoal-tmdb" || { done_with hold_host 1 "$hh_host"; return; }
    stop_timers "$hh_host"
    changed "$hh_host: shoal-tmdb disabled and stopped; $TIMERS stopped"
    echo "held"
    done_with hold_host 0 "$hh_host"
}

cmd_hold() {
    each_host hold_host
}

# the volume carved beside /xfs, checked to be a linear mapping of the drive's partition, its XFS, and fio's
# files written out whole, since a read of an unwritten extent never reaches the drive
prepare_host() {
    pp_host=$1
    if ! on "$pp_host" "sudo -n lvs $VG/$LV > /dev/null 2>&1"; then
        on "$pp_host" "sudo -n lvcreate -y -L $LV_SIZE -n $LV $VG > /dev/null && sudo -n mkfs.xfs -q /dev/$VG/$LV" \
            || { echo "lvcreate or mkfs.xfs failed"; done_with prepare_host 1 "$pp_host"; return; }
        changed "$pp_host: $VG/$LV created ($LV_SIZE), XFS made on it"
    fi
    # device-mapper's name for the volume doubles every hyphen of its group's name
    pp_table=$(on "$pp_host" "sudo -n dmsetup table \$(echo $VG | sed 's/-/--/g')-$LV")
    case $pp_table in
        *" linear "*) echo "dm table: $pp_table" ;;
        *) echo "$VG/$LV is not a linear mapping: $pp_table"; done_with prepare_host 1 "$pp_host"; return ;;
    esac
    mount_volume "$pp_host" || { done_with prepare_host 1 "$pp_host"; return; }
    # every file a run of up to eight rings reads, whatever JOBS a run takes
    ( JOBS=8; FIO_CPUS=0-7; fio_job 60 ) | ssh -o BatchMode=yes "$pp_host" "sudo -n mkdir -p $HOST_DIR && sudo -n tee $HOST_DIR/job.fio > /dev/null"
    on "$pp_host" "sudo -n fio --create_only=1 $HOST_DIR/job.fio > /dev/null" \
        || { echo "fio could not lay out its files"; done_with prepare_host 1 "$pp_host"; return; }
    pp_unwritten=$(on "$pp_host" "for f in $MNT/i465.*; do sudo -n filefrag -v \$f; done | grep -c unwritten")
    [ "$pp_unwritten" = 0 ] || { echo "fio's files hold $pp_unwritten unwritten extents"; done_with prepare_host 1 "$pp_host"; return; }
    on "$pp_host" "ls -l $MNT; df -h $MNT | tail -n 1"
    changed "$pp_host: fio's files laid out on $MNT"
    done_with prepare_host 0 "$pp_host"
}

cmd_prepare() {
    each_host prepare_host
}

# the volume mounted where the job reads it, once a boot
mount_volume() {
    on "$1" "sudo -n mkdir -p $MNT; findmnt -n $MNT > /dev/null || sudo -n mount -o noatime /dev/$VG/$LV $MNT; findmnt -n -o SOURCE,TARGET $MNT"
}

# everything put back: the units stopped, the volume removed, the drop-in removed, the host booted into its
# own default, the kernels this script installed purged, and tmdb's node and the timers enabled and started
restore_host() {
    rs_host=$1
    on "$rs_host" "sudo -n timeout 30 systemctl stop i465-fio i465-bpf i465-contend 2>/dev/null; true"
    if on "$rs_host" "sudo -n test -e $GRUB_DROPIN"; then
        on "$rs_host" "sudo -n rm -f $GRUB_DROPIN && sudo -n update-grub > /dev/null 2>&1" \
            || { echo "$GRUB_DROPIN was not removed"; done_with restore_host 1 "$rs_host"; return; }
        changed "$rs_host: $GRUB_DROPIN removed, update-grub"
        # booted again first, so no kernel this script installed is the running one when it is purged, and
        # no thread an oops left in D state holds the volume
        reboot_host "$rs_host" || { done_with restore_host 1 "$rs_host"; return; }
        changed "$rs_host: booted its own default, $(on "$rs_host" "uname -r")"
        stop_timers "$rs_host"
    fi
    if on "$rs_host" "sudo -n lvs $VG/$LV > /dev/null 2>&1"; then
        on "$rs_host" "findmnt -n $MNT > /dev/null && sudo -n umount $MNT; sudo -n lvremove -y $VG/$LV > /dev/null" \
            || { echo "$VG/$LV was not removed"; done_with restore_host 1 "$rs_host"; return; }
        changed "$rs_host: $VG/$LV removed"
    fi
    on "$rs_host" "sudo -n rmdir $MNT 2>/dev/null; sudo -n rm -rf $HOST_DIR; true"
    if [ -s "$LAB/installed-$rs_host" ]; then
        rs_pkgs=""
        for rs_k in $(sort -u "$LAB/installed-$rs_host"); do rs_pkgs="$rs_pkgs linux-image-$rs_k-generic linux-modules-$rs_k-generic"; done
        on "$rs_host" "sudo -n env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a apt-get purge -y -q $rs_pkgs > /dev/null" \
            || { echo "apt-get purge of$rs_pkgs failed"; done_with restore_host 1 "$rs_host"; return; }
        changed "$rs_host: purged$rs_pkgs"
        rm -f "$LAB/installed-$rs_host"
    fi
    on "$rs_host" "sudo -n systemctl start $TIMERS && sudo -n systemctl enable --now shoal-tmdb" \
        || { echo "the timers or shoal-tmdb did not start"; done_with restore_host 1 "$rs_host"; return; }
    changed "$rs_host: $TIMERS started; shoal-tmdb enabled and started"
    echo "restored: $(on "$rs_host" "uname -r; systemctl is-active shoal-tmdb" | tr '\n' ' ')"
    done_with restore_host 0 "$rs_host"
}

cmd_restore() {
    each_host restore_host
}

# ---------------------------------------------------------------------------------------------
# a kernel booted at the poll queues, and checked

# a host booted again and waited for: its next boot answering ssh and done starting, ten minutes at most
# (m23-lab.sh's reboot_host)
reboot_host() {
    rb_host=$1
    rb_was=$(on "$rb_host" "cat /proc/sys/kernel/random/boot_id")
    [ -n "$rb_was" ] || { echo "gave no boot id"; return 1; }
    # a timer of systemd's own, so the ssh that asks for the reboot returns before it
    on "$rb_host" "sudo -n systemd-run --quiet --on-active=3 systemctl reboot" || { echo "refused its reboot"; return 1; }
    changed "$rb_host: rebooted"
    rb_tries=0
    while :; do
        sleep 10
        rb_now=$(ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2 "$rb_host" \
            "cat /proc/sys/kernel/random/boot_id" 2>/dev/null) || rb_now=""
        if [ -n "$rb_now" ] && [ "$rb_now" != "$rb_was" ]; then break; fi
        rb_tries=$((rb_tries + 1))
        [ "$rb_tries" -lt 60 ] || { echo "did not come back within ten minutes of its reboot"; return 1; }
    done
    # its boot done, so nothing it starts at boot starts under the hold
    on "$rb_host" "timeout 300 systemctl is-system-running --wait > /dev/null 2>&1; true"
}

# a host booted into one kernel at the poll queues, installing that kernel from the archive if it has not got
# it, and checked: the kernel it runs, the drive's queues by type, and that both the drive and the volume poll
boot_host() {
    bh_host=$1; bh_k=$2
    bh_kver=$bh_k-generic
    if ! on "$bh_host" "dpkg-query -W -f '\${db:Status-Abbrev}' linux-image-$bh_kver 2>/dev/null | grep -q '^ii'"; then
        on "$bh_host" "sudo -n env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a apt-get install -y -q --no-install-recommends \
            linux-image-$bh_kver linux-modules-$bh_kver > /dev/null" \
            || { echo "apt-get install of $bh_kver failed"; done_with boot_host 1 "$bh_host"; return; }
        echo "$bh_k" >> "$LAB/installed-$bh_host"
        changed "$bh_host: installed linux-image-$bh_kver and linux-modules-$bh_kver"
    fi
    # the run's boot entry, that kernel under GRUB's advanced submenu
    bh_entry=$(on "$bh_host" "sub=\$(sudo -n grep -m 1 -oE 'gnulinux-advanced-[0-9a-f-]+' /boot/grub/grub.cfg); \
        ent=\$(sudo -n grep -m 1 -oE 'gnulinux-$bh_kver-advanced-[0-9a-f-]+' /boot/grub/grub.cfg); \
        [ -n \"\$sub\" ] && [ -n \"\$ent\" ] && echo \"\$sub>\$ent\"")
    [ -n "$bh_entry" ] || { echo "GRUB names no entry for $bh_kver"; done_with boot_host 1 "$bh_host"; return; }
    printf '# Item 465 (i465-repro.sh): the kernel a run boots, and its drive'"'"'s poll queues\nGRUB_DEFAULT="%s"\nGRUB_CMDLINE_LINUX="$GRUB_CMDLINE_LINUX nvme.poll_queues=%s"\n' \
        "$bh_entry" "$POLL_QUEUES" \
        | ssh -o BatchMode=yes "$bh_host" "sudo -n tee $GRUB_DROPIN > /dev/null && sudo -n update-grub > /dev/null 2>&1" \
        || { echo "$GRUB_DROPIN could not be written, or update-grub failed"; done_with boot_host 1 "$bh_host"; return; }
    # the default GRUB boots with no one-time entry asked, never the line that takes one
    bh_default=$(on "$bh_host" "sudo -n grep -E '^ *set default=' /boot/grub/grub.cfg | grep -v next_entry | head -n 1")
    case $bh_default in *"$bh_entry"*) ;; *) echo "grub.cfg says $bh_default, not $bh_entry"; done_with boot_host 1 "$bh_host"; return ;; esac
    changed "$bh_host: $GRUB_DROPIN written, every boot on $bh_kver at nvme.poll_queues=$POLL_QUEUES; update-grub"
    reboot_host "$bh_host" || { done_with boot_host 1 "$bh_host"; return; }
    stop_timers "$bh_host"
    # what the boot took
    bh_got=$(on "$bh_host" "uname -r")
    [ "$bh_got" = "$bh_kver" ] || { echo "booted $bh_got, not $bh_kver"; done_with boot_host 1 "$bh_host"; return; }
    bh_param=$(on "$bh_host" "cat /sys/module/nvme/parameters/poll_queues")
    bh_split=$(on "$bh_host" "sudo -n journalctl -k -b --no-pager | grep -oE 'nvme[0-9]+: [0-9]+/[0-9]+/[0-9]+ default/read/poll queues' | tail -n 1")
    bh_drive_poll=$(on "$bh_host" "cat /sys/block/nvme0n1/queue/io_poll")
    bh_dm=$(on "$bh_host" "basename \"\$(readlink -f /dev/$VG/$LV)\"")
    bh_dm_poll=$(on "$bh_host" "cat /sys/block/$bh_dm/queue/io_poll")
    bh_tmdb=$(on "$bh_host" "systemctl is-active shoal-tmdb")
    changed "$bh_host: booted $bh_got at nvme.poll_queues=$bh_param: ${bh_split:-no queue line}; io_poll nvme0n1 $bh_drive_poll, $bh_dm ($VG/$LV) $bh_dm_poll; shoal-tmdb $bh_tmdb"
    echo "booted $bh_got: ${bh_split:-no queue line}; io_poll nvme0n1 $bh_drive_poll, $bh_dm $bh_dm_poll; shoal-tmdb $bh_tmdb"
    case $bh_split in *"/$POLL_QUEUES default/read/poll queues") ;; *) echo "the drive took no $POLL_QUEUES poll queues"; done_with boot_host 1 "$bh_host"; return ;; esac
    [ "$bh_drive_poll" = 1 ] && [ "$bh_dm_poll" = 1 ] || { echo "the drive or the volume does not poll"; done_with boot_host 1 "$bh_host"; return; }
    [ "$bh_tmdb" != active ] || { echo "shoal-tmdb runs on a polled boot"; done_with boot_host 1 "$bh_host"; return; }
    mount_volume "$bh_host" > /dev/null || { echo "the volume did not mount"; done_with boot_host 1 "$bh_host"; return; }
    done_with boot_host 0 "$bh_host"
}

cmd_boot() {
    [ $# -eq 1 ] || die "boot takes a kernel version, such as 7.0.0-34"
    each_host boot_host "$1"
}

# ---------------------------------------------------------------------------------------------
# a run

# one run on one host: the panics armed, the probe and the load started as units of their own, then the host
# watched every ten seconds until its kernel reports a fault, it panics and boots again, or the load ends;
# what it found is kept under $OUT
run_host() {
    rh_host=$1; rh_secs=$2
    rh_kver=$(on_brief "$rh_host" "uname -r") || { echo "unreachable"; done_with run_host 1 "$rh_host"; return; }
    rh_k=${rh_kver%-generic}
    rh_poll=$(on_brief "$rh_host" "cat /sys/module/nvme/parameters/poll_queues")
    [ "$rh_poll" = "$POLL_QUEUES" ] || { echo "booted at poll_queues=$rh_poll: boot it first"; done_with run_host 1 "$rh_host"; return; }
    rh_prior=$(on_brief "$rh_host" "sudo -n dmesg | grep -cE '$REPORT_RE'")
    [ "$rh_prior" = 0 ] || { echo "this boot's kernel log already holds a report: boot it again"; done_with run_host 1 "$rh_host"; return; }
    # a boot starts the timers again
    stop_timers "$rh_host"
    mount_volume "$rh_host" > /dev/null || { echo "the volume did not mount"; done_with run_host 1 "$rh_host"; return; }
    if [ "$PANIC" = 1 ]; then
        on_brief "$rh_host" "sudo -n sysctl -q -e $PANIC_SYSCTLS" || { echo "the panic sysctls were refused"; done_with run_host 1 "$rh_host"; return; }
        changed "$rh_host: $PANIC_SYSCTLS, until its next boot"
    fi
    rh_n=1
    while [ -e "$OUT/$rh_host-$rh_k-$rh_n" ]; do rh_n=$((rh_n + 1)); done
    rh_dir=$OUT/$rh_host-$rh_k-$rh_n
    mkdir -p "$rh_dir"
    fio_job "$rh_secs" > "$rh_dir/job.fio"
    bpf_probe > "$rh_dir/probe.bt"
    ssh -o BatchMode=yes "$rh_host" "sudo -n mkdir -p $HOST_DIR && sudo -n tee $HOST_DIR/job.fio > /dev/null" < "$rh_dir/job.fio"
    ssh -o BatchMode=yes "$rh_host" "sudo -n tee $HOST_DIR/probe.bt > /dev/null" < "$rh_dir/probe.bt"
    on_brief "$rh_host" "sudo -n systemctl reset-failed i465-fio i465-bpf i465-contend 2>/dev/null; true"
    # the probe first, so it counts from the load's first read; SIGINT has bpftrace print its maps as it ends
    on_brief "$rh_host" "sudo -n systemd-run --quiet --unit i465-bpf -p KillSignal=SIGINT \
        -p StandardOutput=truncate:$HOST_DIR/probe.txt -p StandardError=truncate:$HOST_DIR/probe.err bpftrace $HOST_DIR/probe.bt"
    # bpftrace takes about five seconds to attach on a Zen1 host; the load waits for it, up to forty
    on_brief "$rh_host" "for i in \$(seq 40); do sudo -n grep -q Attached $HOST_DIR/probe.err 2>/dev/null && exit 0; sleep 1; done; exit 1" \
        || echo "the probe did not attach: its counts will read 0"
    # a busy loop on every cpu, from a file since systemd expands a dollar in a unit's command line
    if [ -n "$CONTEND" ]; then
        contend_script | ssh -o BatchMode=yes "$rh_host" "sudo -n tee $HOST_DIR/contend.sh > /dev/null"
        on_brief "$rh_host" "sudo -n systemd-run --quiet --unit i465-contend sh $HOST_DIR/contend.sh"
    fi
    # the boot it starts on, and how long it had been up as the load started, against which a fault's time is read
    rh_boot=$(on_brief "$rh_host" "cat /proc/sys/kernel/random/boot_id")
    rh_start=$(on_brief "$rh_host" "date +%s")
    # fio takes readonly on its command line only, never in a job: a guard that the raw volume is never written
    rh_ro=; [ -z "$RAW" ] || rh_ro=--readonly
    rh_up0=$(on_brief "$rh_host" "cut -d' ' -f1 /proc/uptime && sudo -n systemd-run --quiet --unit i465-fio -p LimitMEMLOCK=infinity \
        -p StandardOutput=truncate:$HOST_DIR/fio.txt -p StandardError=truncate:$HOST_DIR/fio.err fio $rh_ro $HOST_DIR/job.fio") \
        || { echo "fio's unit did not start"; done_with run_host 1 "$rh_host"; return; }
    rh_what="${rh_secs}s, $JOBS rings on $FIO_CPUS"
    [ "$BSSPLIT" = 4k/10:64k/10:128k/10:256k/20:512k/20:1m/30 ] || rh_what="$rh_what, bssplit=$BSSPLIT"
    [ -z "$CONTEND" ] || rh_what="$rh_what, contended"
    [ -z "$RAW" ] || rh_what="$rh_what, the raw volume read only"
    [ "$PANIC" = 1 ] && rh_what="$rh_what, panics armed"
    # the boot and the moment the load started, in the boot's seconds as its kernel log counts them
    echo "boot_id=$rh_boot uptime=$rh_up0 epoch=$rh_start" > "$rh_dir/start.txt"
    changed "$rh_host: run $rh_n on $rh_kver started ($rh_what)"
    echo "run $rh_n on $rh_kver started ($rh_what)"
    rh_verdict=""; rh_gone=""
    while [ -z "$rh_verdict" ]; do
        sleep 10
        rh_state=$(on_brief "$rh_host" "echo \$(cat /proc/sys/kernel/random/boot_id) \$(sudo -n dmesg | grep -cE '$REPORT_RE') \$(systemctl is-active i465-fio)") || rh_state=""
        if [ -z "$rh_state" ]; then
            # gone: through a stall, its panic and a boot, or a hang nothing turned into a panic
            [ -n "$rh_gone" ] || rh_gone=$(date +%s)
            [ $(( $(date +%s) - rh_gone )) -lt "$GONE_SECS" ] && continue
            rh_verdict=UNREACHABLE
            break
        fi
        rh_gone=""
        set -- $rh_state
        # a unit that failed is kept as failed, where one that exited cleanly is unloaded as inactive
        if [ "$1" != "$rh_boot" ]; then rh_verdict=REBOOTED
        elif [ "$2" != 0 ]; then rh_verdict=REPORTED
        elif [ "$3" = failed ]; then rh_verdict=FIO-FAILED
        elif [ "$3" != active ] && [ "$3" != activating ]; then rh_verdict=CLEAN
        fi
    done
    if [ "$rh_verdict" = UNREACHABLE ]; then
        rh_line="$rh_host $rh_k $rh_n UNREACHABLE after $(( $(date +%s) - rh_start ))s ($rh_what)"
        echo "$(date -u +%FT%TZ) $rh_line" >> "$OUT/runs.txt"
        echo "$rh_line" > "$rh_dir/verdict.txt"
        changed "$rh_host: run $rh_n unreachable for ${GONE_SECS}s: power it off and on by hand"
        echo "UNREACHABLE: power it off and on by hand, then run again"
        done_with run_host 1 "$rh_host"
        return
    fi
    rh_secs_to=""
    if [ "$rh_verdict" = REBOOTED ]; then
        # the boot the run began on, from the journal, as far as it reached the disk before the panic; in
        # seconds since that boot, as the load's start was taken, and named by its id without dashes, as
        # journalctl takes one
        on_brief "$rh_host" "sudo -n journalctl -k -b $(echo "$rh_boot" | tr -d -) --no-pager -o short-monotonic" > "$rh_dir/kernel.log"
        rh_verdict=$(classify "$rh_dir/kernel.log")
        # a boot with no report in what reached the disk is a crash the run cannot name
        [ "$rh_verdict" = NONE ] && rh_verdict=REBOOTED-UNREPORTED
        rh_at=$(first_fault_at "$rh_dir/kernel.log")
        [ -n "$rh_at" ] && rh_secs_to=$(awk -v a="$rh_at" -v b="$rh_up0" 'BEGIN { printf "%.1f", a - b }')
        changed "$rh_host: run $rh_n panicked and booted again, $(on_brief "$rh_host" "uname -r")"
    else
        # the load and the probe stopped, the probe given its time to print; a thread an oops left in D state
        # keeps its unit, so neither stop is waited on for long
        on_brief "$rh_host" "sudo -n timeout 30 systemctl stop i465-contend i465-fio 2>/dev/null; sudo -n timeout 20 systemctl stop i465-bpf; true"
        on_brief "$rh_host" "sudo -n dmesg" > "$rh_dir/kernel.log"
        if [ "$rh_verdict" = REPORTED ]; then
            rh_verdict=$(classify "$rh_dir/kernel.log")
            rh_at=$(first_fault_at "$rh_dir/kernel.log")
            [ -n "$rh_at" ] && rh_secs_to=$(awk -v a="$rh_at" -v b="$rh_up0" 'BEGIN { printf "%.1f", a - b }')
        else
            rh_secs_to=$(on_brief "$rh_host" "echo \$(( \$(date +%s) - $rh_start ))")
        fi
    fi
    # fio's output and the probe's counts, as far as they reached the disk before any crash
    on_brief "$rh_host" "sudo -n cat $HOST_DIR/fio.txt $HOST_DIR/fio.err" > "$rh_dir/fio.txt"
    on_brief "$rh_host" "sudo -n cat $HOST_DIR/probe.txt $HOST_DIR/probe.err" > "$rh_dir/probe.txt"
    on_brief "$rh_host" "uname -a; cat /proc/cmdline" > "$rh_dir/host.txt"
    rh_warns=$(grep -acE "$WARN_RE" "$rh_dir/kernel.log")
    # a load that ran to its end but reported an I/O error is no clean run
    if [ "$rh_verdict" = CLEAN ] && grep -qE 'err= *[1-9]' "$rh_dir/fio.txt"; then rh_verdict=FIO-ERRORS; fi
    rh_deferred=$(grep -aE '^@deferred:' "$rh_dir/probe.txt" | tail -n 1 | awk '{print $2}')
    rh_requeued=$(grep -aE '^@requeued:' "$rh_dir/probe.txt" | tail -n 1 | awk '{print $2}')
    rh_line="$rh_host $rh_k $rh_n $rh_verdict ${rh_secs_to:-?}s deferred=${rh_deferred:-0} requeued=${rh_requeued:-0} warnings=$rh_warns ($rh_what)"
    echo "$(date -u +%FT%TZ) $rh_line" >> "$OUT/runs.txt"
    echo "$rh_line" > "$rh_dir/verdict.txt"
    changed "$rh_host: run $rh_n on $rh_kver ended $rh_verdict"
    echo "$rh_line"
    done_with run_host 0 "$rh_host"
}

cmd_run() {
    [ $# -le 1 ] || die "run takes at most its length in seconds"
    each_host run_host "${1:-1800}"
}

# ---------------------------------------------------------------------------------------------
# what each host is doing

status_host() {
    on_brief "$1" "echo \$(uname -r) up=\$(cut -d. -f1 /proc/uptime)s poll_queues=\$(cat /sys/module/nvme/parameters/poll_queues) \
        io_poll=\$(cat /sys/block/nvme0n1/queue/io_poll) panic_on_rcu_stall=\$(cat /proc/sys/kernel/panic_on_rcu_stall) \
        reports=\$(sudo -n dmesg | grep -cE '$REPORT_RE') tmdb=\$(systemctl is-active shoal-tmdb) \
        fio=\$(systemctl is-active i465-fio) mounted=\$(findmnt -n -o SOURCE $MNT || echo no) \
        dropin=\$(test -e $GRUB_DROPIN && echo yes || echo no)" \
        || echo "unreachable"
    done_with status_host 0 "$1"
}

cmd_status() {
    each_host status_host
    [ -s "$OUT/runs.txt" ] && { echo "runs:"; cat "$OUT/runs.txt"; }
    true
}

# ---------------------------------------------------------------------------------------------

[ $# -ge 1 ] || die "usage: i465-repro.sh snapshot|hold|prepare|boot <kver>|run [secs]|status|restore|verify|job"
verb=$1; shift
case $verb in
    snapshot) cmd_snapshot ;;
    hold) cmd_hold ;;
    prepare) cmd_prepare ;;
    boot) cmd_boot "$@" ;;
    run) cmd_run "$@" ;;
    status) cmd_status ;;
    restore) cmd_restore ;;
    verify) cmd_verify ;;
    job) fio_job "${1:-1800}" ;;
    *) die "no verb $verb" ;;
esac
