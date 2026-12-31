#!/bin/sh
# Spike X25 on the lab: a volume pool's geometry, priced on X24's holder. Three geometries, 1 MiB
# stripes of 4 KiB units (1m4k, preferred), 4 MiB of 64 KiB units with a label a block (4m64k) and
# 4 MiB of 4 KiB units with a header of seven entry blocks (4m4k), each a holder filled whole, then
# random 4 KiB writes (write-through, and write-back with no flush) and reads at depths 1 and 32, and
# after the rounds a cold listing of every holder's chunks; on titan's 970 EVO and europa's Optane,
# side by side (the filesystem plan's page docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry;
# its predictions are shoal-spike-lane/results/x25-predictions.md, committed before the first run).
# Run from the repository root on europa:
#
#   sh shoal-spike-lane/results/x25-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-lane/results/x25-lab.sh build      # the lane's programs, znver1
#   sh shoal-spike-lane/results/x25-lab.sh certs      # the authority and the two leaves, once
#   sh shoal-spike-lane/results/x25-lab.sh stage      # the programs and leaves on europa and titan
#   sh shoal-spike-lane/results/x25-lab.sh check      # refuses what would spoil a run
#   QUICK=1 ROUNDS=1 OUT=target/lab/x25/quick sh shoal-spike-lane/results/x25-lab.sh start
#   sh shoal-spike-lane/results/x25-lab.sh start      # the four rounds, in the unit x25-lab
#   sh shoal-spike-lane/results/x25-lab.sh status     # how far each leg is
#   sh shoal-spike-lane/results/x25-lab.sh stop       # a run ended early, its hosts put back
#   RESUME=1 sh shoal-spike-lane/results/x25-lab.sh start   # carry on past every cell that finished
#   sh shoal-spike-lane/results/x25-lab.sh fetch      # x25-report.md from what the rounds wrote
#   sh shoal-spike-lane/results/x25-lab.sh teardown   # every holder, directory and staged file gone
#   sh shoal-spike-lane/results/x25-lab.sh verify     # every host as its snapshot found it
#
# The legs, run side by side since they share no host, device or link:
#
# - evo: titan's 970 EVO, /xfs/x25/<geometry>, three holders on 127.0.0.1:13510-13512 at cpu 1, the
#   writer on cpus 2-7.
# - optane: europa's Optane, /optane/x25/<geometry>, the same holders at cpu 17, the writer on
#   13-14 and 29-30.
#
# A leg trims its device, starts its three holders on fresh directories, fills each whole in order
# (--place fill --blocks 256, write-back, so no cell meets a stripe's first write and every 64 KiB
# unit holds blocks a 4 KiB write must read around), rests, then runs its rounds: every geometry in
# turn, forward in odd rounds and reversed in even ones, each through d1 and d32 (write-through),
# back d1 and d32 (write-back, no flush) and read d1 and d32, every one 4 KiB and uniformly random
# over the volume, its seed the round's and the cell's, ten seconds' rest between cells; every write
# cell reads back. The holders stay up across rounds, since a holder never starts on a directory
# that holds anything. After the rounds they stop, their directories kept, and x25-list lists each
# geometry's chunks at depths 1 and 32, after sync and drop_caches each time, four times, the order
# alternating; then the directories are removed and the device trimmed. Every cell writes its
# report to OUT, its log, and a facts JSON of its host's drive and data device sectors read and
# written around it; a cell whose holder waited on its ring is marked apply-bound in x25-cells.txt,
# and one that failed, missed or read back wrong is marked so.
#
# For the run every host's tmdb node, e2scrub, fstrim and unattended upgrade timers are held and
# its governor is performance (hyperion's too, so the tmdb cluster stops whole, though no leg runs
# there); all are put back on every way out, and every change to a host is recorded in
# x25-host-changes.txt, which verify checks against the snapshot. It never touches reef.service,
# /var/lib/reef, port 11180, cpu 15 or 31, nor the tmdb cluster's roots and devices
# (/optane/shoal-tmdb*, /optane/shoal, /xfs/shoal-tmdb*, /xfs2, /optane2, /hdd). Never edit this
# file while a run is going: start runs a copy of it, but stop, status and fetch read this one.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/x25}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-lane/results/x25}
# both absolute, so the unit and every subshell find them whatever directory they run in
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
BUILD=${BUILD:-$LAB/znver1/release}
LOGS=${LOGS:-$LAB/logs}
SNAP=$LAB/snap
TLS=$LAB/tls
REMOTE=/var/tmp/x25
CHANGES=$OUT/x25-host-changes.txt
CELLS=$OUT/x25-cells.txt
HOSTS="europa titan hyperion"
ROUNDS=${ROUNDS:-4}
START=${START:-1}
LIST_ROUNDS=${LIST_ROUNDS:-4}
QUICK=${QUICK:-}
RESUME=${RESUME:-}
LEGS=${LEGS:-evo optane}
GEOMETRIES="1m4k 4m64k 4m4k"
CELLS_A_ROUND="through-d1 through-d32 back-d1 back-d32 read-d1 read-d32"
ME=$(id -un)
MYGROUP=$(id -gn)
# the lane's journal, well past depth 32 by a 4 KiB write (note:x24-holders-ring-waits-on-its-applies),
# and the memory each holder's executor registers
RING=67108864
IO_MEMORY=67108864
# the volume each holder is filled with, in MiB: 8 GiB, so 8,192 stripes of 1 MiB and 2,048 of 4 MiB
VOLUME_MIB=8192
# the windows; a quick pass runs every cell short on a smaller volume
WARMUP=5
WINDOW=20
REST=10
SETTLE=60
if [ -n "$QUICK" ]; then
    VOLUME_MIB=1024
    WARMUP=1
    WINDOW=3
    REST=2
    SETTLE=5
    LIST_ROUNDS=1
fi

# a leg's host, its holders' cpu, its writer's cpus, its root, and its drive
leg_host() {
    case $1 in evo) echo titan ;; optane) echo europa ;; esac
}
holder_cpu() {
    case $1 in evo) echo 1 ;; optane) echo 17 ;; esac
}
writer_cpus() {
    case $1 in evo) echo 2-7 ;; optane) echo 13-14,29-30 ;; esac
}
root_of() {
    case $1 in europa) echo /optane ;; *) echo /xfs ;; esac
}
drive_of() {
    case $1 in europa) echo nvme1n1 ;; *) echo nvme0n1 ;; esac
}

# a geometry's port, and its stripes in a volume of VOLUME_MIB
port_of() {
    case $1 in 1m4k) echo 13510 ;; 4m64k) echo 13511 ;; 4m4k) echo 13512 ;; esac
}
stripes_of() {
    case $1 in 1m4k) echo "$VOLUME_MIB" ;; *) echo $((VOLUME_MIB / 4)) ;; esac
}

# run a script on a host, fed on stdin to sh -s so no login shell reads it; europa is here
on() {
    host=$1
    shift
    if [ "$host" = europa ]; then
        printf '%s\n' "$*" | sh -s
    else
        printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s
    fi
}

# append a line to the record of what was changed on the hosts
changed() {
    mkdir -p "$OUT"
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "x25-lab: $*" >&2
    exit 1
}

# the words of a list in the other order
reverse() {
    rv_out=""
    for rv_word in $1; do
        rv_out="$rv_word $rv_out"
    done
    echo "$rv_out"
}

# ---------------------------------------------------------------------------------------------
# a host's state, before and after

snapshot_host() {
    host=$1
    label=$2
    dir="$SNAP/$host-$label"
    mkdir -p "$dir"
    on "$host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; \
        for u in shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; do echo \"\$u \$(systemctl is-active \$u)\"; done" > "$dir/state.txt"
    on "$host" "systemctl list-units --all --no-legend --plain 'x25*' 'shoal-*' | awk '{print \$1}' | sort" > "$dir/units.txt"
    on "$host" "ls -d /optane/x25* /xfs/x25* 2>/dev/null; ls /run/systemd/system 2>/dev/null | grep -e x25 ; true" > "$dir/paths.txt"
    if [ "$host" = europa ]; then
        # reef is recorded, never touched
        echo "reef.service $(systemctl is-active reef.service)" >> "$dir/state.txt"
    fi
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
            echo "$h: as its snapshot found it"
        else
            echo "$h: differs from its snapshot:"
            cat "$SNAP/$h.diff"
            vf_status=1
        fi
        on "$h" "[ -e $REMOTE ] && echo '$h: $REMOTE is staged (teardown removes it)'; true"
    done
    # the tmdb cluster: every member up and a member again
    vf_up=$(cd examples/tmdb_dataset && "$REPO/target/deploy/release/tmdb-dataset-loader" status -i ../../tmdb_cluster.yaml 2>&1 | grep -cE ' voter +up +member ')
    echo "tmdb: $vf_up of 3 members up"
    [ "$vf_up" = 3 ] || vf_status=1
    return $vf_status
}

# ---------------------------------------------------------------------------------------------
# the programs, the leaves, and each leg host's copy of them

cmd_build() {
    # one build at a time: glommio's build script runs liburing's configure in the shared checkout
    CARGO_TARGET_DIR="$LAB/znver1" RUSTFLAGS="-C target-cpu=znver1" \
        cargo build --release -p shoal-spike-lane --bins --examples || die "the lane's build failed"
    sha256sum "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/x25-list"
}

cmd_certs() {
    if [ -f "$TLS/ca.pem" ]; then
        echo "$TLS holds an authority already; kept"
        return 0
    fi
    "$BUILD/examples/x24_certs" --dir "$TLS" holder=127.0.0.1 writer=127.0.0.1 || die "the leaves were not minted"
}

cmd_stage() {
    [ -x "$BUILD/x24-holder" ] && [ -x "$BUILD/x24-writer" ] && [ -x "$BUILD/x25-list" ] || die "no programs under $BUILD: build first"
    [ -f "$TLS/ca.pem" ] || die "no leaves under $TLS: certs first"
    for lg in evo optane; do
        h=$(leg_host "$lg")
        on "$h" "mkdir -p $REMOTE/bin $REMOTE/tls $REMOTE/out && chmod 700 $REMOTE/tls"
        if [ "$h" = europa ]; then
            cp "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/x25-list" "$REMOTE/bin/" && cp "$TLS"/*.pem "$REMOTE/tls/"
        else
            scp -q "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/x25-list" "$h:$REMOTE/bin/" && scp -q "$TLS"/*.pem "$h:$REMOTE/tls/"
        fi || die "$h: staging failed"
        on "$h" "sha256sum $REMOTE/bin/x24-holder $REMOTE/bin/x24-writer $REMOTE/bin/x25-list"
        changed "$h: $REMOTE staged (x24-holder, x24-writer, x25-list, leaves)"
    done
}

# ---------------------------------------------------------------------------------------------
# what would spoil a run, refused before anything is held

# another session's lab or shoal unit: anything but the tmdb node, which the run holds, and this
# run's own unit
others_running() {
    for h in $HOSTS; do
        or_units=$(on "$h" "systemctl list-units --state=active --no-legend --plain 'shoal-*' '*-lab*' 'x2*' | awk '{print \$1}' | grep -v -x -e shoal-tmdb.service -e x25-lab.service; true")
        [ -z "$or_units" ] || die "$h runs $(echo $or_units): another session's run, or one of this script's left over"
    done
}

# every leg host has room: / under 96%, its data root under 85% and room there for three volumes
room() {
    for lg in $LEGS; do
        h=$(leg_host "$lg")
        rm_root=$(on "$h" "df --output=pcent / | tail -1 | tr -dc 0-9")
        rm_data=$(on "$h" "df --output=pcent $(root_of $h) | tail -1 | tr -dc 0-9")
        [ "$rm_root" -lt 96 ] || die "$h's / is $rm_root% full"
        [ "$rm_data" -lt 85 ] || die "$h's $(root_of $h) is $rm_data% full"
    done
}
room_for_volumes() {
    for lg in $LEGS; do
        h=$(leg_host "$lg")
        rv_free=$(on "$h" "df --output=avail -BM $(root_of $h) | tail -1 | tr -dc 0-9")
        rv_need=$((VOLUME_MIB * 3 + 8192))
        [ "$rv_free" -gt "$rv_need" ] || die "$h's $(root_of $h) has $rv_free MiB free, under the $rv_need three volumes and a margin take"
    done
}

cmd_check() {
    sh -n "$0" || die "$0 does not parse"
    for p in x24-holder x24-writer x25-list examples/x24_certs; do
        [ -x "$BUILD/$p" ] || die "$BUILD/$p is not built"
    done
    others_running
    room
    room_for_volumes
    for lg in $LEGS; do
        h=$(leg_host "$lg")
        # the counters every cell reads, and the ports every holder takes, free
        on "$h" "test -r /sys/class/block/$(drive_of $h)/stat && findmnt -n $(root_of $h) > /dev/null" \
            || die "$h: $(drive_of $h) or $(root_of $h) is not there"
        ch_ports=$(on "$h" "ss -Hltn | awk '{print \$4}' | grep -E ':1351[012]\$'; true")
        [ -z "$ch_ports" ] || die "$h listens on a port this run takes: $ch_ports"
        on "$h" "[ -x $REMOTE/bin/x25-list ] && [ -f $REMOTE/tls/ca.pem ]" || die "$h is not staged"
        ch_staged=$(on "$h" "sha256sum $REMOTE/bin/x24-holder $REMOTE/bin/x24-writer $REMOTE/bin/x25-list | awk '{print \$1}'")
        ch_built=$(sha256sum "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/x25-list" | awk '{print $1}')
        [ "$ch_staged" = "$ch_built" ] || die "$h's staged programs are not $BUILD's: stage again"
        if on "$h" "ls -d $(root_of $h)/x25 2>/dev/null" | grep -q .; then
            die "$h holds $(root_of $h)/x25 already: teardown first"
        fi
        on "$h" "sudo -n true" || die "$h: sudo -n is refused"
        echo "$h: $(on "$h" "systemctl is-active shoal-tmdb") tmdb, governor $(on "$h" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"), / $(on "$h" "df --output=pcent / | tail -1 | tr -d ' '"), $(root_of $h) $(on "$h" "df --output=pcent $(root_of $h) | tail -1 | tr -d ' '")"
    done
    echo "check: clean"
}

# ---------------------------------------------------------------------------------------------
# the hosts held for a run, and put back: the tmdb node stopped, the scrub, trim and unattended
# upgrade timers held once an upgrade already running is done (needrestart restarts every unit a
# library is mapped in, Resolved #306), governors at performance. A host's governor is kept from
# its first hold until a restore puts it back, so a hold after a killed run keeps the one it found

hold() {
    for h in $HOSTS; do
        [ -s "$LAB/governor-$h" ] || on "$h" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" > "$LAB/governor-$h"
        on "$h" "sudo -n systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
            while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do sleep 10; done; \
            sudo -n cpupower frequency-set -g performance > /dev/null"
        changed "$h: shoal-tmdb and the e2scrub, fstrim and apt-daily timers stopped; governor performance (was $(cat "$LAB/governor-$h"))"
    done
}

restore() {
    # every holder down first and its directory removed
    for lg in evo optane; do
        holders_down "$lg"
        on "$(leg_host "$lg")" "rmdir $(root_of "$(leg_host "$lg")")/x25 2>/dev/null; true"
    done
    for h in $HOSTS; do
        if [ -s "$LAB/governor-$h" ]; then
            rs_was=$(cat "$LAB/governor-$h")
            on "$h" "sudo -n cpupower frequency-set -g $rs_was > /dev/null"
        else
            rs_was="left as it is, since no hold recorded one"
        fi
        on "$h" "sudo -n systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer shoal-tmdb"
        changed "$h: governor $rs_was; the e2scrub, fstrim and apt-daily timers and shoal-tmdb started"
        rm -f "$LAB/governor-$h"
    done
}

# ---------------------------------------------------------------------------------------------
# a leg's holders, one a geometry, each a system unit on its host run as this user, so it outlives
# ssh

holders_up() {
    hu_leg=$1
    hu_host=$(leg_host "$hu_leg")
    hu_root=$(root_of "$hu_host")
    for g in $GEOMETRIES; do
        on "$hu_host" "mkdir -p $hu_root/x25 && [ ! -e $hu_root/x25/$g ] && sudo -n systemd-run --quiet --unit=x25-holder-$g \
            --uid=$ME --gid=$MYGROUP -p LimitMEMLOCK=infinity -p LimitNOFILE=524288 --collect \
            $REMOTE/bin/x24-holder --listen 127.0.0.1:$(port_of $g) --dir $hu_root/x25/$g --cpu $(holder_cpu $hu_leg) \
            --geometry $g --ring-bytes $RING --io-memory $IO_MEMORY \
            --cert $REMOTE/tls/holder.pem --key $REMOTE/tls/holder-key.pem --ca $REMOTE/tls/ca.pem" \
            || { echo "x25-lab: $hu_host: holder $g was not started (is $hu_root/x25/$g there already?)" >&2; return 1; }
        changed "$hu_host: transient unit x25-holder-$g on 127.0.0.1:$(port_of $g), $hu_root/x25/$g"
    done
    # every holder listening before anything writes to it: each writes its journal ahead first
    for g in $GEOMETRIES; do
        hu_tries=0
        until on "$hu_host" "ss -Hltn 'sport = :$(port_of $g)' | grep -q '127.0.0.1:$(port_of $g)'"; do
            hu_tries=$((hu_tries + 1))
            if [ $hu_tries -ge 120 ] || ! on "$hu_host" "systemctl is-active -q x25-holder-$g"; then
                on "$hu_host" "sudo -n journalctl -u x25-holder-$g --no-pager -n 20" >&2
                echo "x25-lab: holder $g never listened" >&2
                return 1
            fi
            sleep 1
        done
    done
}

# a leg's holders stopped, their directories kept for the listing
holders_stop() {
    hs_host=$(leg_host "$1")
    for g in $GEOMETRIES; do
        if on "$hs_host" "systemctl list-units --all --no-legend --plain x25-holder-$g.service | grep -q ."; then
            on "$hs_host" "sudo -n systemctl stop x25-holder-$g; sudo -n systemctl reset-failed x25-holder-$g 2>/dev/null; true"
            changed "$hs_host: x25-holder-$g stopped"
        fi
    done
}

# a leg's holders stopped, and each directory removed once its holder is gone, never while it runs
holders_down() {
    holders_stop "$1"
    hd_host=$(leg_host "$1")
    hd_root=$(root_of "$hd_host")
    for g in $GEOMETRIES; do
        if on "$hd_host" "[ -e $hd_root/x25/$g ]"; then
            on "$hd_host" "systemctl is-active -q x25-holder-$g || rm -rf -- $hd_root/x25/$g"
            changed "$hd_host: $hd_root/x25/$g removed"
        fi
    done
}

# ---------------------------------------------------------------------------------------------
# a host's drive and data device sectors, read and written, as "host kind device read written",
# and the facts JSON of a cell from two of them

counters() {
    host=$1
    on "$host" "d=\$(readlink -f \$(findmnt -no SOURCE $(root_of $host))); d=\${d##*/}; \
        echo $host drive $(drive_of $host) \$(awk '{print \$3, \$7}' /sys/class/block/$(drive_of $host)/stat); \
        echo $host data \$d \$(awk '{print \$3, \$7}' /sys/class/block/\$d/stat)"
    echo "clock $(date +%s.%N)"
}

facts() {
    python3 -I -c '
import json, sys

def read(path):
    """Each counter line by its host and kind, and the clock"""
    rows, clock = {}, None
    for line in open(path):
        word = line.split()
        if not word:
            continue
        if word[0] == "clock":
            clock = float(word[1])
            continue
        rows[(word[0], word[1])] = (word[2], [int(value) for value in word[3:]])
    return rows, clock

# the difference of every counter read both times on the same device
before, start = read(sys.argv[1])
after, end = read(sys.argv[2])
hosts = {}
for (host, kind), (device, values) in sorted(after.items()):
    was = before.get((host, kind))
    if was is None or was[0] != device:
        continue
    did = [now - then for now, then in zip(values, was[1])]
    hosts.setdefault(host, {})[kind] = {"device": device, "read_bytes": did[0] * 512, "written_bytes": did[1] * 512}
json.dump({"secs": round(end - start, 3), "hosts": hosts}, open(sys.argv[3], "w"), indent=2, sort_keys=True)
' "$1" "$2" "$3"
}

# ---------------------------------------------------------------------------------------------
# the cells

# run a program on a leg's host, its JSON and its log brought back to a directory here; its exit
# status is the program's
remote_run() {
    rr_host=$1
    rr_dir=$2
    rr_label=$3
    rr_cmd=$4
    if [ "$rr_host" = europa ]; then
        on europa "$rr_cmd --out $rr_dir/$rr_label.json > $rr_dir/$rr_label.log 2>&1"
        return $?
    fi
    on "$rr_host" "$rr_cmd --out $REMOTE/out/$rr_label.json > $REMOTE/out/$rr_label.log 2>&1"
    rr_status=$?
    scp -q "$rr_host:$REMOTE/out/$rr_label.log" "$rr_dir/"
    scp -q "$rr_host:$REMOTE/out/$rr_label.json" "$rr_dir/" 2>/dev/null
    on "$rr_host" "rm -f $REMOTE/out/$rr_label.json $REMOTE/out/$rr_label.log"
    return $rr_status
}

# the writer against one geometry's holder on a leg's host
writer() {
    wr_leg=$1
    wr_geometry=$2
    wr_dir=$3
    wr_label=$4
    shift 4
    remote_run "$(leg_host "$wr_leg")" "$wr_dir" "$wr_label" "taskset -c $(writer_cpus "$wr_leg") $REMOTE/bin/x24-writer \
--holder $wr_geometry=127.0.0.1:$(port_of $wr_geometry) --geometry $wr_geometry --stripes $(stripes_of $wr_geometry) --iface lo \
--cert $REMOTE/tls/writer.pem --key $REMOTE/tls/writer-key.pem --ca $REMOTE/tls/ca.pem $*"
}

# whether a cell's report is one to quote: every write or read taken, read back as written, and
# whether it waited on its ring, which marks it apply-bound
lane_marks() {
    python3 -I -c '
import json, sys
report = json.load(open(sys.argv[1]))
marks = []
if report["failures"]:
    marks.append("failures %d" % report["failures"])
if any(holder["misses"] for holder in report["holders"]):
    marks.append("misses")
if (report.get("read_back") or {}).get("mismatches"):
    marks.append("mismatches %d" % report["read_back"]["mismatches"])
waits = sum(holder["ring_waits"] for holder in report["holders"])
if waits:
    marks.append("apply-bound ring_waits %d" % waits)
print(" ".join(marks))
' "$1" 2>/dev/null || echo "no report"
}

# record a cell's outcome: ok, marked, or failed
record() {
    rc_label=$1
    rc_status=$2
    rc_marks=$3
    if [ "$rc_status" -ne 0 ]; then
        echo "$rc_label failed ${rc_marks:-exit $rc_status}" >> "$CELLS"
    elif [ -n "$rc_marks" ]; then
        echo "$rc_label marked $rc_marks" >> "$CELLS"
    else
        echo "$rc_label ok" >> "$CELLS"
    fi
}

# a holder filled whole in order: 1 MiB writes, write-back, depth 8, every block of its volume once,
# its wall time from the first write to the last apply recorded for the copy rate a listing is
# judged against; a fill always waits on its ring, so that is not marked
fill() {
    fl_leg=$1
    fl_geometry=$2
    fl_label="fill-$fl_leg-$fl_geometry"
    fl_host=$(leg_host "$fl_leg")
    counters "$fl_host" > "$LOGS/$fl_label.before"
    fl_start=$(date +%s.%N)
    writer "$fl_leg" "$fl_geometry" "$OUT" "$fl_label" --place fill --blocks 256 --mode back --flush-every 0 \
        --depth 8 --writes "$VOLUME_MIB" --warmup 0 --window 3600 --skip-read-back
    fl_status=$?
    fl_end=$(date +%s.%N)
    counters "$fl_host" > "$LOGS/$fl_label.after"
    facts "$LOGS/$fl_label.before" "$LOGS/$fl_label.after" "$OUT/$fl_label.facts.json"
    echo "$fl_start $fl_end $VOLUME_MIB" > "$OUT/$fl_label.wall"
    fl_marks=$(lane_marks "$OUT/$fl_label.json" | sed 's/ *apply-bound ring_waits [0-9]*//')
    record "$fl_label" "$fl_status" "$fl_marks"
    return $fl_status
}

# one timed cell: a geometry, a kind (through, back or read) and a depth, its seed the round's and
# the cell's so no two cells draw the same places
cell() {
    ce_leg=$1
    ce_geometry=$2
    ce_kind=$3
    ce_depth=$4
    ce_seed=$5
    ce_label=$6
    case $ce_kind in
        through) ce_args="--mode through" ;;
        back) ce_args="--mode back --flush-every 0" ;;
        read) ce_args="--op read --skip-read-back" ;;
    esac
    ce_host=$(leg_host "$ce_leg")
    counters "$ce_host" > "$LOGS/$ce_label.before"
    # shellcheck disable=SC2086
    writer "$ce_leg" "$ce_geometry" "$OUT" "$ce_label" $ce_args --blocks 1 --depth "$ce_depth" --seed "$ce_seed" \
        --warmup "$WARMUP" --window "$WINDOW"
    ce_status=$?
    counters "$ce_host" > "$LOGS/$ce_label.after"
    facts "$LOGS/$ce_label.before" "$LOGS/$ce_label.after" "$OUT/$ce_label.facts.json"
    record "$ce_label" "$ce_status" "$(lane_marks "$OUT/$ce_label.json")"
}

# one listing: the page cache, dentries and inodes dropped, then every chunk of a geometry's
# directory read cold at a depth, pinned where the holders ran
listing() {
    li_leg=$1
    li_geometry=$2
    li_depth=$3
    li_label=$4
    li_host=$(leg_host "$li_leg")
    li_root=$(root_of "$li_host")
    on "$li_host" "sync && echo 3 | sudo -n tee /proc/sys/vm/drop_caches > /dev/null"
    counters "$li_host" > "$LOGS/$li_label.before"
    remote_run "$li_host" "$OUT" "$li_label" "$REMOTE/bin/x25-list --dir $li_root/x25/$li_geometry/chunks \
--geometry $li_geometry --depth $li_depth --cpu $(holder_cpu $li_leg)"
    li_status=$?
    counters "$li_host" > "$LOGS/$li_label.after"
    facts "$LOGS/$li_label.before" "$LOGS/$li_label.after" "$OUT/$li_label.facts.json"
    record "$li_label" "$li_status" ""
}

# whether a cell finished in an earlier start, which RESUME keeps
done_before() {
    [ -n "$RESUME" ] && [ -f "$CELLS" ] && grep -q -e "^$1 ok\$" -e "^$1 marked " "$CELLS"
}

# one leg, whole: its device trimmed, its holders up and filled, every round, the listings, and
# everything it made removed
leg() {
    lg_leg=$1
    lg_host=$(leg_host "$lg_leg")
    lg_root=$(root_of "$lg_host")
    echo "== $(date -u +%FT%TZ) $lg_leg on $lg_host: fresh holders, a volume of $VOLUME_MIB MiB each"
    holders_down "$lg_leg"
    on "$lg_host" "sudo -n fstrim $lg_root || true"
    holders_up "$lg_leg" || die "the $lg_leg holders did not come up"
    for g in $GEOMETRIES; do
        echo "== $(date -u +%T) $lg_leg: filling $g"
        fill "$lg_leg" "$g" || die "filling $g on $lg_leg failed; see $OUT/fill-$lg_leg-$g.log"
        tail -n 1 "$CELLS"
    done
    sleep "$SETTLE"
    lg_round=$START
    while [ "$lg_round" -le "$ROUNDS" ]; do
        room
        lg_geometries=$GEOMETRIES
        lg_cells=$CELLS_A_ROUND
        if [ $((lg_round % 2)) -eq 0 ]; then
            lg_geometries=$(reverse "$lg_geometries")
            lg_cells=$(reverse "$lg_cells")
        fi
        echo "== $(date -u +%FT%TZ) round $lg_round, $lg_leg: $lg_geometries"
        lg_index=0
        for g in $lg_geometries; do
            for lg_cell in $lg_cells; do
                lg_index=$((lg_index + 1))
                lg_kind=${lg_cell%-d*}
                lg_depth=${lg_cell##*-d}
                lg_label="r$lg_round-$lg_leg-$g-$lg_kind-d$lg_depth"
                if done_before "$lg_label"; then
                    echo "== $lg_label finished before; kept"
                    continue
                fi
                echo "== $(date -u +%T) $lg_label"
                cell "$lg_leg" "$g" "$lg_kind" "$lg_depth" $((lg_round * 1000 + lg_index)) "$lg_label"
                tail -n 1 "$CELLS"
                sleep "$REST"
            done
        done
        lg_round=$((lg_round + 1))
    done
    # the listings, cold, on directories no holder writes
    holders_stop "$lg_leg"
    lg_list=1
    while [ "$lg_list" -le "$LIST_ROUNDS" ]; do
        lg_geometries=$GEOMETRIES
        lg_depths="1 32"
        if [ $((lg_list % 2)) -eq 0 ]; then
            lg_geometries=$(reverse "$lg_geometries")
            lg_depths=$(reverse "$lg_depths")
        fi
        for g in $lg_geometries; do
            for lg_depth in $lg_depths; do
                lg_label="l$lg_list-$lg_leg-$g-d$lg_depth"
                if done_before "$lg_label"; then
                    echo "== $lg_label finished before; kept"
                    continue
                fi
                echo "== $(date -u +%T) $lg_label"
                listing "$lg_leg" "$g" "$lg_depth" "$lg_label"
                tail -n 1 "$CELLS"
            done
        done
        lg_list=$((lg_list + 1))
    done
    holders_down "$lg_leg"
    on "$lg_host" "rmdir $lg_root/x25 2>/dev/null; sudo -n fstrim $lg_root || true"
    echo "== $(date -u +%FT%TZ) $lg_leg done"
}

# the facts every table is labelled with
facts_file() {
    {
        echo "# X25 facts, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "tree: $(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo ' (uncommitted changes)')"
        echo "rustc: $(rustc --version)"
        echo "legs: $LEGS; rounds: $START to $ROUNDS; listing rounds: $LIST_ROUNDS; volume $VOLUME_MIB MiB a geometry; warm-up $WARMUP s, window $WINDOW s; ring $RING${QUICK:+; quick}"
        sha256sum "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/x25-list"
        for lg in $LEGS; do
            h=$(leg_host "$lg")
            echo "## $lg: $h"
            on "$h" "uname -r; lscpu | grep -E '^Model name'; cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_driver"
            on "$h" "findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS -T $(root_of $h)"
            on "$h" "lsblk -dno NAME,MODEL,SIZE | grep -i nvme; grep MemTotal /proc/meminfo"
            on "$h" "xfs_info $(root_of $h) 2>/dev/null | head -3; true"
        done
    } > "$OUT/x25-facts.txt" 2>&1
}

# the legs, inside the unit, side by side: refused beside another run, the hosts held, put back on
# every way out
cmd_run() {
    mkdir -p "$OUT" "$LOGS" "$LAB/run"
    others_running
    room
    room_for_volumes
    facts_file
    hold
    trap restore EXIT
    trap 'exit 143' INT TERM
    rn_pids=""
    for rn_leg in $LEGS; do
        rm -f "$LAB/run/$rn_leg.status"
        ( leg "$rn_leg"; echo $? > "$LAB/run/$rn_leg.status" ) > "$LAB/run/$rn_leg.log" 2>&1 &
        rn_pids="$rn_pids $!"
    done
    for rn_pid in $rn_pids; do
        wait "$rn_pid"
    done
    for rn_leg in $LEGS; do
        echo "== $(date -u +%FT%TZ) $rn_leg: exit $(cat "$LAB/run/$rn_leg.status" 2>/dev/null || echo none)"
    done
    python3 -I "$REPO/shoal-spike-lane/results/x25-report.py" "$OUT" > "$OUT/x25-report.md" || echo "x25-lab: the report failed" >&2
}

# the run in a unit of its own on europa, from a copy of this script, so a dropped ssh stops
# nothing; it refuses a manual stop or restart (needrestart once restarted a run's unit, Resolved
# #306), so stop is what ends it
cmd_start() {
    if systemctl is-active -q x25-lab; then
        die "x25-lab is running already: status, or stop"
    fi
    cmd_check
    mkdir -p "$LAB/run" "$OUT"
    cp "$0" "$LAB/run/x25-lab.sh"
    sudo -n systemd-run --unit=x25-lab --uid="$ME" --gid="$MYGROUP" --collect \
        -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        -p KillMode=mixed -p TimeoutStopSec=900 -p WorkingDirectory="$REPO" \
        --setenv=HOME="$HOME" --setenv=PATH="$PATH" --setenv=LAB="$LAB" --setenv=OUT="$OUT" \
        --setenv=ROUNDS="$ROUNDS" --setenv=START="$START" --setenv=LEGS="$LEGS" --setenv=LIST_ROUNDS="$LIST_ROUNDS" \
        ${QUICK:+--setenv=QUICK=1} ${RESUME:+--setenv=RESUME=1} \
        sh -c "exec sh $LAB/run/x25-lab.sh run >> $LAB/run/run.log 2>&1" || die "the unit did not start"
    echo "started x25-lab; sh $0 status (its log is $LAB/run/run.log, each leg's $LAB/run/<leg>.log)"
}

# a run ended early with its hosts put back: the script is signalled, then each leg and whatever
# it waits on, so its trap runs
cmd_stop() {
    st_main=$(systemctl show x25-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "x25-lab is not running"
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_grand in $st_child $(pgrep -P "$st_child"); do
            for st_great in $st_grand $(pgrep -P "$st_grand"); do
                kill -INT "$st_great" 2>/dev/null
            done
        done
    done
    st_tries=0
    while systemctl is-active -q x25-lab; do
        st_tries=$((st_tries + 1))
        [ $st_tries -lt 180 ] || die "x25-lab is still running"
        sleep 5
    done
    tail -n 5 "$LAB/run/run.log"
}

cmd_status() {
    echo "x25-lab: $(systemctl is-active x25-lab)"
    tail -n 4 "$LAB/run/run.log" 2>/dev/null
    for lg in $LEGS; do
        echo "-- $lg"
        tail -n 3 "$LAB/run/$lg.log" 2>/dev/null
    done
    if [ -f "$CELLS" ]; then
        echo "cells: $(grep -c ' ok$' "$CELLS") ok, $(grep -c ' marked ' "$CELLS") marked, $(grep -c ' failed' "$CELLS") failed"
    fi
}

cmd_fetch() {
    python3 -I shoal-spike-lane/results/x25-report.py "$OUT" > "$OUT/x25-report.md" || die "the report failed"
    cp "$OUT/x25-report.md" shoal-spike-lane/results/x25-report.md
    echo "wrote $OUT/x25-report.md and shoal-spike-lane/results/x25-report.md"
}

cmd_teardown() {
    for lg in evo optane; do
        h=$(leg_host "$lg")
        holders_down "$lg"
        on "$h" "rmdir $(root_of $h)/x25 2>/dev/null; rm -rf -- $REMOTE"
        changed "$h: $REMOTE removed"
    done
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    build) cmd_build ;;
    certs) cmd_certs ;;
    stage) cmd_stage ;;
    check) cmd_check ;;
    start) cmd_start ;;
    run) cmd_run ;;
    status) cmd_status ;;
    stop) cmd_stop ;;
    fetch) cmd_fetch ;;
    teardown) cmd_teardown ;;
    verify) cmd_verify ;;
    *)
        echo "usage: x25-lab.sh snapshot | build | certs | stage | check | start | status | stop | fetch | teardown | verify" >&2
        exit 2
        ;;
esac
