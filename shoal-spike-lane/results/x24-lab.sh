#!/bin/sh
# Spike X24 on the lab: one 4 KiB write three ways, the object store's write in place (default and
# staged), the lane write-through, and the lane write-back with a flush every 32 writes or none, at
# depths 1 and 32 on the 970 EVO behind 1 GbE and on the Optane on loopback; and forwarding through
# one holder against fanning out from the host on 1 GbE, 4 KiB to 1 MiB (the filesystem plan's page
# docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways; its predictions are
# shoal-spike-lane/results/x24-predictions.md, committed before the first run). Run from the
# repository root on europa:
#
#   sh shoal-spike-lane/results/x24-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-lane/results/x24-lab.sh build      # the lane's programs, then tmdb's, znver1
#   sh shoal-spike-lane/results/x24-lab.sh certs      # the authority and every leaf, once
#   sh shoal-spike-lane/results/x24-lab.sh stage      # the lane's programs and leaves on every host
#   sh shoal-spike-lane/results/x24-lab.sh check      # refuses what would spoil a run
#   QUICK=1 ROUNDS=1 OUT=target/lab/x24/quick sh shoal-spike-lane/results/x24-lab.sh start
#   sh shoal-spike-lane/results/x24-lab.sh start      # the four rounds, in the unit x24-lab
#   sh shoal-spike-lane/results/x24-lab.sh status     # how far the unit is
#   sh shoal-spike-lane/results/x24-lab.sh stop       # a run ended early, its hosts put back
#   RESUME=1 sh shoal-spike-lane/results/x24-lab.sh start   # carry on past every cell that finished
#   sh shoal-spike-lane/results/x24-lab.sh fetch      # x24-report.md from what the rounds wrote
#   sh shoal-spike-lane/results/x24-lab.sh teardown   # every holder, directory and staged file gone
#   sh shoal-spike-lane/results/x24-lab.sh verify     # every host as its snapshot found it
#
# The legs, each run in every round:
#
# - lab: the writer on europa (cpus 12-14 and 28-30), three holders on 172.16.2.x:13500 (europa's on
#   /optane/x24/h at cpu 16, titan's and hyperion's on /xfs/x24/h at cpu 1), and five arms at 4 KiB,
#   each at depths 1 and 32: the object store's patch100 into 1 MiB objects with small_writes 64KiB
#   (obj-default) and 0 (obj-staged), on a cluster of the bench's own deployed fresh for each, and
#   the lane write-through (through), write-back with a flush every 32 (back32) and with none (back0).
# - loop: the same five arms on europa's loopback, three holders on 127.0.0.11-13:13500 under
#   /optane/x24/loop-<i> (cpus 17, 21, 25), the writer on 13-14 and 29-30.
# - fwd: the writer on titan (cpus 2-7, enp3s0), holders hyperion (/xfs/x24/h, cpu 1) and two on
#   europa's Optane (/optane/x24/h0 and h1 on 13500 and 13501, cpus 16 and 17); write-through fanned
#   out (fan) against forwarded through hyperion (forward), 1 to 256 blocks at depths 1 and 32.
#
# Legs and arms run forward in odd rounds and the other way in even ones, ten seconds' rest between
# cells. A leg's holders start on fresh directories, are primed with 4096 writes so every stripe's
# chunk is made before anything is timed, and are taken down and their directories removed at its
# end; the devices are trimmed after it, as X8's were. Every side runs under the product's mutual
# kTLS. Every cell writes its report to OUT (the writer's JSON, or the bench's capture), its log, and
# a facts JSON of every host's drive, data device and link counters around it; a cell whose holder
# waited on its ring, missed a write or read back wrong is marked in x24-cells.txt.
#
# For the run every host's tmdb node, e2scrub, fstrim and unattended upgrade timers are held and
# its governor is performance; all are put back on every way out, and every change to a host is
# recorded in x24-host-changes.txt, which verify checks against the snapshot. It never touches
# reef.service, /var/lib/reef, port 11180, cpu 15 or 31, nor the tmdb cluster's roots and devices
# (/optane/shoal-tmdb*, /optane/shoal, /xfs/shoal-tmdb*, /xfs2, /optane2, /hdd). Never edit this
# file while a run is going: start runs a copy of it, but stop, status and fetch read this one.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/x24}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-lane/results/x24}
# both absolute, so the unit and every subshell find them whatever directory they run in
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
BUILD=${BUILD:-$LAB/znver1/release}
LOGS=${LOGS:-$LAB/logs}
SNAP=$LAB/snap
TLS=$LAB/tls
REMOTE=/var/tmp/x24
CHANGES=$OUT/x24-host-changes.txt
CELLS=$OUT/x24-cells.txt
HOSTS="europa titan hyperion"
ROUNDS=${ROUNDS:-4}
START=${START:-1}
QUICK=${QUICK:-}
RESUME=${RESUME:-}
LEGS=${LEGS:-lab loop fwd}
ME=$(id -un)
MYGROUP=$(id -gn)
# the lane's journal: past depth by the largest write by far, so no write waits on the applies
# (note:x24-holders-ring-waits-on-its-applies), and the memory its executor registers
RING_SMALL=67108864
RING_LARGE=536870912
IO_MEMORY=67108864
# the windows, the forward's sizes and the object store's timings; a quick pass runs every cell short
WARMUP=5
WINDOW=20
REST=10
FWD_BLOCKS="1 4 16 32 64 128 256"
OBJ_TIMES="--preload 1024 --duration 30 --warmup 5"
if [ -n "$QUICK" ]; then
    WARMUP=1
    WINDOW=3
    REST=2
    FWD_BLOCKS="1 256"
    OBJ_TIMES="--preload 64 --duration 5 --warmup 1"
fi

# each host's 1 GbE or 2.5 GbE link, its drive, and the filesystem its holders and nodes are on
iface_of() {
    case $1 in europa) echo br0 ;; *) echo enp3s0 ;; esac
}
drive_of() {
    case $1 in europa) echo nvme1n1 ;; *) echo nvme0n1 ;; esac
}
root_of() {
    case $1 in europa) echo /optane ;; *) echo /xfs ;; esac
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
    echo "x24-lab: $*" >&2
    exit 1
}

# ---------------------------------------------------------------------------------------------
# a leg's shape: its holders as "name host addr port dir cpu leaf", and its writer's host, cpus,
# link and ring

holders_of() {
    case $1 in
        lab) printf '%s\n' "europa europa 172.16.2.10 13500 /optane/x24/h 16 europa" \
            "titan titan 172.16.2.4 13500 /xfs/x24/h 1 titan" \
            "hyperion hyperion 172.16.2.5 13500 /xfs/x24/h 1 hyperion" ;;
        loop) printf '%s\n' "loop-1 europa 127.0.0.11 13500 /optane/x24/loop-1 17 loop" \
            "loop-2 europa 127.0.0.12 13500 /optane/x24/loop-2 21 loop" \
            "loop-3 europa 127.0.0.13 13500 /optane/x24/loop-3 25 loop" ;;
        fwd) printf '%s\n' "hyperion hyperion 172.16.2.5 13500 /xfs/x24/h 1 hyperion" \
            "h0 europa 172.16.2.10 13500 /optane/x24/h0 16 europa" \
            "h1 europa 172.16.2.10 13501 /optane/x24/h1 17 europa" ;;
    esac
}
writer_host() {
    case $1 in fwd) echo titan ;; *) echo europa ;; esac
}
writer_cpus() {
    case $1 in lab) echo 12-14,28-30 ;; loop) echo 13-14,29-30 ;; fwd) echo 2-7 ;; esac
}
writer_iface() {
    case $1 in lab) echo br0 ;; loop) echo lo ;; fwd) echo enp3s0 ;; esac
}
ring_of() {
    case $1 in fwd) echo $RING_LARGE ;; *) echo $RING_SMALL ;; esac
}

# a leg's arms, and the words of a list in the other order
arms_of() {
    case $1 in fwd) echo "fan forward" ;; *) echo "obj-default obj-staged through back32 back0" ;; esac
}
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
    on "$host" "systemctl list-units --all --no-legend --plain 'x24*' '*-bench*' 'shoal-*' | awk '{print \$1}' | sort" > "$dir/units.txt"
    on "$host" "ls -d /optane/x24* /optane/shoal-x24* /xfs/x24* /xfs/shoal-x24* /opt/shoal-deploy/x24* 2>/dev/null; ls /run/systemd/system 2>/dev/null | grep -e x24 -e '-bench' ; true" > "$dir/paths.txt"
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
# the programs, the leaves, and every host's copy of them

cmd_build() {
    # one after the other, never at once: glommio's build script runs liburing's configure in the
    # shared checkout (CLAUDE.md)
    CARGO_TARGET_DIR="$LAB/znver1" RUSTFLAGS="-C target-cpu=znver1" \
        cargo build --release -p shoal-spike-lane --bins --examples || die "the lane's build failed"
    CARGO_TARGET_DIR="$LAB/znver1" RUSTFLAGS="-C target-cpu=znver1" \
        cargo build --release -p tmdb-dataset || die "tmdb's build failed"
    sha256sum "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/tmdb-dataset-node" "$BUILD/tmdb-dataset-loader"
}

cmd_certs() {
    if [ -f "$TLS/ca.pem" ]; then
        echo "$TLS holds an authority already; kept"
        return 0
    fi
    "$BUILD/examples/x24_certs" --dir "$TLS" europa=172.16.2.10 titan=172.16.2.4 hyperion=172.16.2.5 \
        loop=127.0.0.11,127.0.0.12,127.0.0.13 writer=172.16.2.10,172.16.2.4 || die "the leaves were not minted"
}

cmd_stage() {
    [ -x "$BUILD/x24-holder" ] && [ -x "$BUILD/x24-writer" ] || die "no programs under $BUILD: build first"
    [ -f "$TLS/ca.pem" ] || die "no leaves under $TLS: certs first"
    for h in $HOSTS; do
        on "$h" "mkdir -p $REMOTE/bin $REMOTE/tls $REMOTE/out && chmod 700 $REMOTE/tls"
        if [ "$h" = europa ]; then
            cp "$BUILD/x24-holder" "$BUILD/x24-writer" "$REMOTE/bin/" && cp "$TLS"/*.pem "$REMOTE/tls/"
        else
            scp -q "$BUILD/x24-holder" "$BUILD/x24-writer" "$h:$REMOTE/bin/" && scp -q "$TLS"/*.pem "$h:$REMOTE/tls/"
        fi || die "$h: staging failed"
        on "$h" "sha256sum $REMOTE/bin/x24-holder $REMOTE/bin/x24-writer"
        changed "$h: $REMOTE staged (x24-holder, x24-writer, leaves)"
    done
}

# ---------------------------------------------------------------------------------------------
# what would spoil a run, refused before anything is held

# another session's lab or shoal unit: anything but the tmdb node, which the run holds, and this
# run's own unit
others_running() {
    for h in $HOSTS; do
        or_units=$(on "$h" "systemctl list-units --state=active --no-legend --plain 'shoal-*' '*-lab*' 'x24*' | awk '{print \$1}' | grep -v -x -e shoal-tmdb.service -e x24-lab.service; true")
        [ -z "$or_units" ] || die "$h runs $(echo $or_units): another session's run, or one of this script's left over"
    done
}

# every root has room: / under 96%, each data root under 85%
room() {
    for h in $HOSTS; do
        rm_root=$(on "$h" "df --output=pcent / | tail -1 | tr -dc 0-9")
        rm_data=$(on "$h" "df --output=pcent $(root_of $h) | tail -1 | tr -dc 0-9")
        [ "$rm_root" -lt 96 ] || die "$h's / is $rm_root% full"
        [ "$rm_data" -lt 85 ] || die "$h's $(root_of $h) is $rm_data% full"
    done
}

# no host runs a cluster the bench made: a run killed before its teardown leaves one up
no_bench_cluster() {
    for h in $HOSTS; do
        nb_units=$(on "$h" "systemctl list-units --all --plain --no-legend 'shoal-*-bench*' | awk '{print \$1}' | tr '\n' ' '")
        [ -z "$nb_units" ] || die "$h runs ${nb_units}of a cluster the bench made: the loader's destroy -i <its capture's inventory.bench.yml> --yes, with SHOAL_DEPLOY_HOME=$LAB/state, takes it down"
    done
}

cmd_check() {
    sh -n "$0" || die "$0 does not parse"
    for p in x24-holder x24-writer tmdb-dataset-node tmdb-dataset-loader examples/x24_certs; do
        [ -x "$BUILD/$p" ] || die "$BUILD/$p is not built"
    done
    others_running
    room
    no_bench_cluster
    for h in $HOSTS; do
        # the counters every cell reads, and the ports every holder and node takes, free
        on "$h" "test -r /sys/class/block/$(drive_of $h)/stat && test -r /sys/class/net/$(iface_of $h)/statistics/tx_bytes && findmnt -n $(root_of $h) > /dev/null" \
            || die "$h: $(drive_of $h), $(iface_of $h) or $(root_of $h) is not there"
        ch_ports=$(on "$h" "ss -Hltn | awk '{print \$4}' | grep -E ':(1350[01]|1360[012]|1370[012])\$'; true")
        [ -z "$ch_ports" ] || die "$h listens on a port this run takes: $ch_ports"
        on "$h" "[ -x $REMOTE/bin/x24-holder ] && [ -f $REMOTE/tls/ca.pem ]" || die "$h is not staged"
        if on "$h" "ls -d /optane/x24 /xfs/x24 /optane/shoal-x24* /xfs/shoal-x24* 2>/dev/null" | grep -q .; then
            die "$h holds an x24 directory already: teardown first"
        fi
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
    # every holder down first, its directory removed, and every pool directory a cell made
    for leg in lab loop fwd; do
        holders_down "$leg"
        pools_down "$leg"
    done
    for h in $HOSTS; do
        on "$h" "rmdir $(root_of $h)/x24 2>/dev/null; true"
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
# a leg's holders, each a system unit on its host run as this user, so it outlives ssh

holders_up() {
    hu_leg=$1
    hu_ring=$(ring_of "$hu_leg")
    holders_of "$hu_leg" | while read -r name host addr port dir cpu leaf; do
        on "$host" "mkdir -p ${dir%/*} && [ ! -e $dir ] && sudo -n systemd-run --quiet --unit=x24-holder-$name \
            --uid=$ME --gid=$MYGROUP -p LimitMEMLOCK=infinity -p LimitNOFILE=524288 --collect \
            $REMOTE/bin/x24-holder --listen $addr:$port --dir $dir --cpu $cpu --ring-bytes $hu_ring \
            --io-memory $IO_MEMORY --cert $REMOTE/tls/$leaf.pem --key $REMOTE/tls/$leaf-key.pem --ca $REMOTE/tls/ca.pem" \
            || { echo "x24-lab: $host: holder $name was not started (is $dir there already?)" >&2; exit 1; }
        changed "$host: transient unit x24-holder-$name on $addr:$port, $dir"
    done || return 1
    # every holder listening before anything writes to it: each writes its journal ahead first
    holders_of "$hu_leg" | while read -r name host addr port dir cpu leaf; do
        hu_tries=0
        until on "$host" "ss -Hltn 'sport = :$port' | grep -q '$addr:$port'"; do
            hu_tries=$((hu_tries + 1))
            if [ $hu_tries -ge 120 ] || ! on "$host" "systemctl is-active -q x24-holder-$name"; then
                on "$host" "sudo -n journalctl -u x24-holder-$name --no-pager -n 20" >&2
                echo "x24-lab: holder $name never listened" >&2
                exit 1
            fi
            sleep 1
        done
    done
}

# a leg's holders stopped, and each directory removed once its holder is gone, never while it runs
holders_down() {
    holders_of "$1" | while read -r name host addr port dir cpu leaf; do
        if on "$host" "systemctl list-units --all --no-legend --plain x24-holder-$name.service | grep -q ."; then
            on "$host" "sudo -n systemctl stop x24-holder-$name; sudo -n systemctl reset-failed x24-holder-$name 2>/dev/null; true"
            changed "$host: x24-holder-$name stopped"
        fi
        if on "$host" "[ -e $dir ]"; then
            on "$host" "systemctl is-active -q x24-holder-$name || rm -rf -- $dir"
            changed "$host: $dir removed"
        fi
    done
}

# ---------------------------------------------------------------------------------------------
# the object store's side: the tmdb schema's Posters bucket on a cluster of the bench's own, its
# inventory modelled on stores-lab.sh's with tmdb's resources, every root and pool device on the
# holders' filesystems; the bench moves each root and device to <path>-bench and every port by 100

# every pool device the bench's copy of a leg's cluster names, as "host path"
pools_of() {
    case $1 in
        lab) printf '%s\n' "europa /optane/shoal-x24-pool-bench" "titan /xfs/shoal-x24-pool-bench" "hyperion /xfs/shoal-x24-pool-bench" ;;
        loop) printf '%s\n' "europa /optane/shoal-x24-loop-1-pool-bench" "europa /optane/shoal-x24-loop-2-pool-bench" "europa /optane/shoal-x24-loop-3-pool-bench" ;;
        *) ;;
    esac
}

# every root the bench's copy of a leg's cluster writes, as "host path"
roots_of() {
    case $1 in
        lab) printf '%s\n' "europa /optane/shoal-x24-bench" "titan /xfs/shoal-x24-bench" "hyperion /xfs/shoal-x24-bench" ;;
        loop) printf '%s\n' "europa /optane/shoal-x24-loop-1-bench" "europa /optane/shoal-x24-loop-2-bench" "europa /optane/shoal-x24-loop-3-bench" ;;
        *) ;;
    esac
}

# each pool device made by hand, which a deploy refuses to find missing, owned by the nodes' user
pools_up() {
    pools_of "$1" | while read -r host path; do
        on "$host" "[ -e $path ] || sudo -n install -d -o shoal -g shoal $path" || exit 1
        changed "$host: $path made"
    done
}

# every root and pool device a cell's cluster wrote, removed once no bench cluster runs; never a
# path but these
pools_down() {
    for pd_host in $HOSTS; do
        if on "$pd_host" "systemctl list-units --all --plain --no-legend 'shoal-*-bench*' | grep -q ."; then
            echo "x24-lab: $pd_host still runs a bench cluster; its directories are kept" >&2
            return 1
        fi
    done
    { pools_of "$1"; roots_of "$1"; } | while read -r host path; do
        if on "$host" "[ -e $path ]"; then
            on "$host" "sudo -n rm -rf -- $path"
            changed "$host: $path removed"
        fi
    done
}

# a leg's inventory, with the pool's small_writes as an arm sets it
inventory() {
    iv_leg=$1
    iv_small=$2
    iv_path=$3
    mkdir -p "${iv_path%/*}"
    if [ "$iv_leg" = loop ]; then
        loop_inventory "$iv_small" "$iv_path"
        return
    fi
    cat > "$iv_path" <<YAML
# X24's object store on the lab, written by x24-lab.sh: the tmdb schema with tmdb_cluster.yaml's
# resources, every root and its one pool device on the filesystem the holders are on, 4 KiB writes
# in place into 1 MiB objects with small_writes $iv_small
name: x24
server: $BUILD/tmdb-dataset-node
ports:
  client: 13600
  peer: 13601
  control: 13602
replication_factor: 3
control_voters: 3
retire_after: 15s
groups:
  bd795i:
    storage:
      latency: /optane/shoal-x24
    resources:
      cores: 6
      memory: 8Gi
      control_core_shared: false
      object_cpus: [16, 7]
    devices:
      - {path: /optane/shoal-x24-pool, class: ssd}
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-x24
    resources:
      cores: 5
      memory: 8Gi
      control_core_shared: false
      object_cpus: [1, 7]
    devices:
      - {path: /xfs/shoal-x24-pool, class: ssd}
    wal_commit_delay: 2ms
tracing: Warn
user: shoal
admin: admin
object_timings:
  reclaim_grace: 5s
  reclaim_poll: 2s
pools:
  fast:
    class: ssd
    redundancy: {replicas: 3}
    failure_domain: host
    small_writes: $iv_small
buckets:
  Posters: {pool: fast}
nodes:
- name: europa
  address: 172.16.2.10
  group: bd795i
- name: titan
  group: v1000
- name: hyperion
  group: v1000
YAML
}

# the loop leg's: three nodes on europa as stores-lab.sh places them, each a control core and three
# shard cores of 1-12 and its object executor on the control core's other thread (17, 21, 25, where
# the loop leg's holders are); cores 13-15 are the writer's and reef's
loop_inventory() {
    li_small=$1
    li_path=$2
    {
        cat <<YAML
# X24's object store on europa's loopback, written by x24-lab.sh: three tmdb nodes over
# 127.0.0.11-13, every root and its pool device on the Optane, small_writes $li_small
name: x24loop
server: $BUILD/tmdb-dataset-node
ports:
  client: 13600
  peer: 13601
  control: 13602
replication_factor: 3
control_voters: 3
retire_after: 15s
tracing: Warn
user: shoal
admin: admin
object_timings:
  reclaim_grace: 5s
  reclaim_poll: 2s
pools:
  fast:
    class: ssd
    redundancy: {replicas: 3}
    failure_domain: host
    small_writes: $li_small
buckets:
  Posters: {pool: fast}
nodes:
YAML
        for i in 1 2 3; do
            li_control=$(((i - 1) * 4 + 1))
            li_exclude=""
            for core in $(seq 0 15); do
                if [ "$core" -lt "$li_control" ] || [ "$core" -gt $((li_control + 3)) ]; then
                    li_exclude="$li_exclude${li_exclude:+, }$core"
                fi
            done
            cat <<YAML
  - name: loop-$i
    ssh: europa
    address: 127.0.0.1$i
    resources:
      cores: 3
      exclude_cores: [$li_exclude]
      control_core: $li_control
      memory: 4Gi
      object_cpus: [$((li_control + 16))]
    storage:
      latency: /optane/shoal-x24-loop-$i
    devices:
      - {path: /optane/shoal-x24-loop-$i-pool, class: ssd}
    wal_commit_delay: 3ms
YAML
        done
    } > "$li_path"
}

# ---------------------------------------------------------------------------------------------
# every host's drive, data device and link counters, as "host kind device values...", and the
# facts JSON of a cell from two of them

counters() {
    for h in $HOSTS; do
        on "$h" "d=\$(readlink -f \$(findmnt -no SOURCE $(root_of $h))); d=\${d##*/}; \
            echo $h drive $(drive_of $h) \$(awk '{print \$7}' /sys/class/block/$(drive_of $h)/stat); \
            echo $h data \$d \$(awk '{print \$7}' /sys/class/block/\$d/stat); \
            echo $h link $(iface_of $h) \$(cat /sys/class/net/$(iface_of $h)/statistics/rx_bytes) \$(cat /sys/class/net/$(iface_of $h)/statistics/tx_bytes)"
    done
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
    if kind == "link":
        hosts.setdefault(host, {})["link"] = {"iface": device, "rx_bytes": did[0], "tx_bytes": did[1]}
    else:
        hosts.setdefault(host, {})[kind] = {"device": device, "written_bytes": did[0] * 512}
json.dump({"secs": round(end - start, 3), "hosts": hosts}, open(sys.argv[3], "w"), indent=2, sort_keys=True)
' "$1" "$2" "$3"
}

# ---------------------------------------------------------------------------------------------
# the cells

# the writer for a leg on its host, its JSON and its log written to a directory here; its exit
# status is the writer's
writer() {
    wr_leg=$1
    wr_dir=$2
    wr_label=$3
    shift 3
    wr_host=$(writer_host "$wr_leg")
    wr_holders=$(holders_of "$wr_leg" | while read -r name host addr port dir cpu leaf; do printf ' --holder %s=%s:%s' "$name" "$addr" "$port"; done)
    wr_cmd="taskset -c $(writer_cpus "$wr_leg") $REMOTE/bin/x24-writer$wr_holders --stripes 64 --iface $(writer_iface "$wr_leg") \
--cert $REMOTE/tls/writer.pem --key $REMOTE/tls/writer-key.pem --ca $REMOTE/tls/ca.pem $*"
    if [ "$wr_host" = europa ]; then
        # shellcheck disable=SC2086
        $wr_cmd --out "$wr_dir/$wr_label.json" > "$wr_dir/$wr_label.log" 2>&1
        return $?
    fi
    on "$wr_host" "$wr_cmd --out $REMOTE/out/$wr_label.json > $REMOTE/out/$wr_label.log 2>&1"
    wr_status=$?
    scp -q "$wr_host:$REMOTE/out/$wr_label.log" "$wr_dir/"
    scp -q "$wr_host:$REMOTE/out/$wr_label.json" "$wr_dir/" 2>/dev/null
    on "$wr_host" "rm -f $REMOTE/out/$wr_label.json $REMOTE/out/$wr_label.log"
    return $wr_status
}

# a leg's holders primed: 4096 writes at depth 32 touch every stripe, so each chunk is made whole
# (a 1 MiB file written and synced) before any cell is timed and never counted in one
prime() {
    writer "$1" "$LOGS" "$2-prime" --mode back --depth 32 --blocks 1 --writes 4096 --warmup 0 --window 600 --skip-read-back
}

# whether a lane cell's report is one to quote: every write taken, read back as written, no ring wait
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
    marks.append("ring_waits %d" % waits)
print(" ".join(marks))
' "$1" 2>/dev/null || echo "no report"
}

lane_cell() {
    lc_leg=$1
    lc_arm=$2
    lc_depth=$3
    lc_blocks=$4
    lc_label=$5
    case $lc_arm in
        through) lc_mode="--mode through" ;;
        back32) lc_mode="--mode back --flush-every 32" ;;
        back0) lc_mode="--mode back --flush-every 0" ;;
        fan) lc_mode="--mode through --send fan" ;;
        forward) lc_mode="--mode through --send forward --via hyperion" ;;
    esac
    counters > "$LOGS/$lc_label.before"
    # shellcheck disable=SC2086
    writer "$lc_leg" "$OUT" "$lc_label" $lc_mode --depth "$lc_depth" --blocks "$lc_blocks" --warmup "$WARMUP" --window "$WINDOW"
    lc_status=$?
    counters > "$LOGS/$lc_label.after"
    facts "$LOGS/$lc_label.before" "$LOGS/$lc_label.after" "$OUT/$lc_label.facts.json"
    lc_marks=$(lane_marks "$OUT/$lc_label.json")
    if [ "$lc_status" -ne 0 ]; then
        echo "$lc_label failed ${lc_marks:-exit $lc_status}" >> "$CELLS"
    elif [ -n "$lc_marks" ]; then
        echo "$lc_label marked $lc_marks" >> "$CELLS"
    else
        echo "$lc_label ok" >> "$CELLS"
    fi
}

obj_cell() {
    oc_leg=$1
    oc_arm=$2
    oc_depths=$3
    oc_label=$4
    oc_small=64KiB
    [ "$oc_arm" = obj-staged ] && oc_small=0
    oc_inv=$LAB/inventories/$oc_label.yml
    oc_cap=$LAB/captures/$oc_label
    no_bench_cluster
    inventory "$oc_leg" "$oc_small" "$oc_inv"
    pools_up "$oc_leg" || die "the pool directories of $oc_label were not made"
    counters > "$LOGS/$oc_label.before"
    # shellcheck disable=SC2086
    (cd examples/tmdb_dataset && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c "$(writer_cpus "$oc_leg")" "$BUILD/tmdb-dataset-loader" bench run -i "$oc_inv" \
        --dataset "$REPO/shoal-spike/results/stores-objects" --objects patch100 --object-sizes 1MiB \
        --concurrency "$oc_depths" $OBJ_TIMES --runs 1 --drop-caches --max-used 85 \
        --between-arms delete --settle "sleep 10 && $BUILD/tmdb-dataset-loader reclaim wait -i $oc_cap/inventory.bench.yml --steady 6 --timeout 900" \
        --basic --label "$oc_label" --out "$oc_cap" --overwrite) > "$OUT/$oc_label.log" 2>&1
    oc_status=$?
    counters > "$LOGS/$oc_label.after"
    facts "$LOGS/$oc_label.before" "$LOGS/$oc_label.after" "$OUT/$oc_label.facts.json"
    [ -f "$oc_cap/bench.json" ] && cp "$oc_cap/bench.json" "$OUT/$oc_label.json"
    pools_down "$oc_leg"
    if [ "$oc_status" -eq 0 ] && [ -f "$OUT/$oc_label.json" ]; then
        echo "$oc_label ok" >> "$CELLS"
    else
        echo "$oc_label failed exit $oc_status" >> "$CELLS"
    fi
}

# whether a cell finished in an earlier start, which RESUME keeps
done_before() {
    [ -n "$RESUME" ] && [ -f "$CELLS" ] && grep -q -e "^$1 ok\$" -e "^$1 marked " "$CELLS"
}

# one leg of a round: its holders up and primed, every cell in the round's order, all down after
leg() {
    lg_leg=$1
    lg_round=$2
    lg_arms=$(arms_of "$lg_leg")
    lg_depths="1 32"
    lg_blocks=$FWD_BLOCKS
    if [ $((lg_round % 2)) -eq 0 ]; then
        lg_arms=$(reverse "$lg_arms")
        lg_depths=$(reverse "$lg_depths")
        lg_blocks=$(reverse "$lg_blocks")
    fi
    room
    echo "== $(date -u +%FT%TZ) round $lg_round, $lg_leg: $lg_arms"
    holders_down "$lg_leg"
    holders_up "$lg_leg" || die "the $lg_leg holders did not come up"
    prime "$lg_leg" "r$lg_round-$lg_leg" || die "priming the $lg_leg holders failed; see $LOGS/r$lg_round-$lg_leg-prime.log"
    for lg_arm in $lg_arms; do
        case $lg_arm in
            obj-*)
                lg_label="r$lg_round-$lg_leg-$lg_arm"
                if done_before "$lg_label"; then
                    echo "== $lg_label finished before; kept"
                    continue
                fi
                echo "== $(date -u +%T) $lg_label"
                obj_cell "$lg_leg" "$lg_arm" "$(echo $lg_depths | tr ' ' ',')" "$lg_label"
                tail -n 1 "$CELLS"
                sleep "$REST" ;;
            *)
                for lg_depth in $lg_depths; do
                    lg_sizes=1
                    [ "$lg_leg" = fwd ] && lg_sizes=$lg_blocks
                    for lg_size in $lg_sizes; do
                        lg_label="r$lg_round-$lg_leg-$lg_arm-d$lg_depth-b$lg_size"
                        if done_before "$lg_label"; then
                            echo "== $lg_label finished before; kept"
                            continue
                        fi
                        echo "== $(date -u +%T) $lg_label"
                        lane_cell "$lg_leg" "$lg_arm" "$lg_depth" "$lg_size" "$lg_label"
                        tail -n 1 "$CELLS"
                        sleep "$REST"
                    done
                done ;;
        esac
    done
    holders_down "$lg_leg"
    # the devices trimmed of what the holders and the clusters wrote, so the next leg starts alike
    on europa "sudo -n fstrim /optane || true"
    for h in titan hyperion; do
        on "$h" "sudo -n fstrim /xfs || true"
    done
}

# the facts every table is labelled with
facts_file() {
    {
        echo "# X24 facts, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "tree: $(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo ' (uncommitted changes)')"
        echo "rustc: $(rustc --version)"
        echo "legs: $LEGS; rounds: $START to $ROUNDS; warm-up $WARMUP s, window $WINDOW s; fwd blocks: $FWD_BLOCKS; object store: $OBJ_TIMES${QUICK:+; quick}"
        sha256sum "$BUILD/x24-holder" "$BUILD/x24-writer" "$BUILD/tmdb-dataset-node" "$BUILD/tmdb-dataset-loader"
        for h in $HOSTS; do
            echo "## $h"
            on "$h" "uname -r; lscpu | grep -E '^Model name'; cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_driver"
            on "$h" "findmnt -no TARGET,SOURCE,FSTYPE,OPTIONS -T $(root_of $h)"
            on "$h" "echo $(iface_of $h) \$(cat /sys/class/net/$(iface_of $h)/speed 2>/dev/null) Mb/s"
            on "$h" "lsblk -dno NAME,MODEL,SIZE | grep -i nvme; grep MemTotal /proc/meminfo"
        done
    } > "$OUT/x24-facts.txt" 2>&1
}

# the rounds, inside the unit: refused beside another run, the hosts held, put back on every way out
cmd_run() {
    mkdir -p "$OUT" "$LOGS"
    others_running
    room
    no_bench_cluster
    facts_file
    hold
    trap restore EXIT
    trap 'exit 143' INT TERM
    rn_round=$START
    while [ "$rn_round" -le "$ROUNDS" ]; do
        rn_legs=$LEGS
        [ $((rn_round % 2)) -eq 0 ] && rn_legs=$(reverse "$LEGS")
        for rn_leg in $rn_legs; do
            leg "$rn_leg" "$rn_round"
        done
        rn_round=$((rn_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every round done"
    python3 -I "$REPO/shoal-spike-lane/results/x24-report.py" "$OUT" > "$OUT/x24-report.md" || echo "x24-lab: the report failed" >&2
}

# the rounds in a unit of their own on europa, from a copy of this script, so a dropped ssh stops
# nothing; it refuses a manual stop or restart (needrestart once restarted a run's unit, Resolved
# #306), so stop is what ends it
cmd_start() {
    if systemctl is-active -q x24-lab; then
        die "x24-lab is running already: status, or stop"
    fi
    cmd_check
    mkdir -p "$LAB/run" "$OUT"
    cp "$0" "$LAB/run/x24-lab.sh"
    sudo -n systemd-run --unit=x24-lab --uid="$ME" --gid="$MYGROUP" --collect \
        -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        -p KillMode=mixed -p TimeoutStopSec=900 -p WorkingDirectory="$REPO" \
        --setenv=HOME="$HOME" --setenv=PATH="$PATH" --setenv=LAB="$LAB" --setenv=OUT="$OUT" \
        --setenv=ROUNDS="$ROUNDS" --setenv=START="$START" --setenv=LEGS="$LEGS" \
        ${QUICK:+--setenv=QUICK=1} ${RESUME:+--setenv=RESUME=1} \
        sh -c "exec sh $LAB/run/x24-lab.sh run >> $LAB/run/run.log 2>&1" || die "the unit did not start"
    echo "started x24-lab; sh $0 status (its log is $LAB/run/run.log)"
}

# a run ended early with its hosts put back: the script is signalled, then whatever it waits on
# (the writer, or the bench, which takes down its own cluster on an interrupt), so its trap runs
cmd_stop() {
    st_main=$(systemctl show x24-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "x24-lab is not running"
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_grand in $st_child $(pgrep -P "$st_child"); do
            kill -INT "$st_grand" 2>/dev/null
        done
    done
    st_tries=0
    while systemctl is-active -q x24-lab; do
        st_tries=$((st_tries + 1))
        [ $st_tries -lt 180 ] || die "x24-lab is still running"
        sleep 5
    done
    tail -n 5 "$LAB/run/run.log"
}

cmd_status() {
    echo "x24-lab: $(systemctl is-active x24-lab)"
    tail -n 8 "$LAB/run/run.log" 2>/dev/null
    if [ -f "$CELLS" ]; then
        echo "cells: $(grep -c ' ok$' "$CELLS") ok, $(grep -c ' marked ' "$CELLS") marked, $(grep -c ' failed' "$CELLS") failed"
    fi
}

cmd_fetch() {
    python3 -I shoal-spike-lane/results/x24-report.py "$OUT" > "$OUT/x24-report.md" || die "the report failed"
    cp "$OUT/x24-report.md" shoal-spike-lane/results/x24-report.md
    echo "wrote $OUT/x24-report.md and shoal-spike-lane/results/x24-report.md"
}

cmd_teardown() {
    for leg in lab loop fwd; do
        holders_down "$leg"
        pools_down "$leg"
    done
    for h in $HOSTS; do
        on "$h" "rmdir $(root_of $h)/x24 2>/dev/null; rm -rf -- $REMOTE"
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
        echo "usage: x24-lab.sh snapshot | build | certs | stage | check | start | status | stop | fetch | teardown | verify" >&2
        exit 2
        ;;
esac
