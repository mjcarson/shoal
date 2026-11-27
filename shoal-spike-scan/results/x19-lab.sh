#!/bin/sh
# X19 on the lab: what a scan costs at its edges (docs/src/future-work/scans/spikes.md, X19). Run from
# the repository root on europa:
#
#   sh shoal-spike-scan/results/x19-lab.sh snapshot     # every host's state, before anything
#   sh shoal-spike-scan/results/x19-lab.sh build        # the spike's driver (native) and node (znver1)
#   sh shoal-spike-scan/results/x19-lab.sh check        # the spike's worktree clean and built
#   QUICK=1 sh shoal-spike-scan/results/x19-lab.sh start inproc   # one quick round in process
#   sh shoal-spike-scan/results/x19-lab.sh start inproc            # E2, E1 and E4 on europa, in a unit
#   sh shoal-spike-scan/results/x19-lab.sh start cluster           # E3 on the side cluster, in a unit
#   LEGS="wide wide256" TAG=-after372 sh shoal-spike-scan/results/x19-lab.sh start inproc   # some legs again
#   sh shoal-spike-scan/results/x19-lab.sh status | stop | fetch | verify
#   TAG=-after374 sh shoal-spike-scan/results/x19-lab.sh fetch        # one tag's in-process records alone (none:
#                                                                     # the untagged ones), the record's set
#
# The build is branch x19-spike's in target/lab/x19/wt-spike (spike code, never merged): ScanSupport with
# items 370 to 372 and 374 fixed, and X19's switches. In process, on europa: a standalone node of the spike's
# EdgeLab schema in the driver's own process, its storage on a scratch directory of the Optane (and of
# the disk, for E4's second half), four shards, the driver's client threads on cpus 12-15. On the side
# cluster: X18's hosts and cores with a name, ports and roots of their own, the spike's ListLab schema
# of eight buckets each bound to an inline-only pool of its own threshold, 1 KiB to 16 MiB.
#
# The tmdb node, the hosts' maintenance timers and their governors are held for a run and put back on
# every way out; every change is recorded in x19-host-changes.txt, which `verify` checks against the
# snapshot. Never edit this file while a run's unit runs: `start` runs a copy of it. Never touch /,
# /xfs, /optane and /hdd beyond the spike's own x19 directories, which a run makes and removes.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/x19}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
SPIKE=${SPIKE:-$LAB/wt-spike}
DRIVER=$LAB/target/release/x19
NODE=$LAB/deploy/release/x19-node
SNAP=$LAB/snap
CHANGES=$OUT/x19-host-changes.txt
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
# the in-process legs a run takes, and a tag its records' names carry, so a leg run again is kept apart
LEGS=${LEGS:-wide wide256 empty filter filter-unpaced filter-hdd}
TAG=${TAG:-}
QUICKFLAG=
[ -n "${QUICK:-}" ] && QUICKFLAG=--quick

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it; europa is here
on() {
    host=$1; shift
    if [ "$host" = europa ]; then printf '%s\n' "$*" | sh -s; else printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s; fi
}

# append a line to the record of what was changed on the hosts
changed() {
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "x19-lab: $*" >&2
    exit 1
}

# ---------------------------------------------------------------------------------------------
# a host's state, before and after

snapshot_host() {
    sn_host=$1; sn_label=$2
    sn_dir="$SNAP/$sn_host-$sn_label"
    mkdir -p "$sn_dir"
    on "$sn_host" "systemctl list-unit-files --state=enabled --no-legend --plain | awk '{print \$1}' | sort" > "$sn_dir/units-enabled.txt"
    on "$sn_host" "systemctl list-units --all --plain --no-legend 'shoal-*' | awk '{print \$1, \$3}' | sort" > "$sn_dir/units-shoal.txt"
    on "$sn_host" "ls -d /xfs/shoal-x19* /optane/shoal-x19* /optane/x19* /hdd/x19* /opt/shoal-deploy/x19* 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
    on "$sn_host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        cat /proc/sys/net/ipv4/tcp_slow_start_after_idle" > "$sn_dir/state.txt"
}

cmd_snapshot() {
    for h in europa titan hyperion; do
        snapshot_host "$h" before
        echo "snapshot $h -> $SNAP/$h-before"
    done
}

cmd_verify() {
    vf_status=0
    for h in europa titan hyperion; do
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

hold() {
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

# every root a run writes has room, and no host's own root, titan's syslog's, is near full
roots_ok() {
    for h in $HELD; do
        case $h in europa) ro_roots="/optane /hdd" ;; *) ro_roots="/xfs" ;; esac
        for ro_root in $ro_roots; do
            ro_used=$(on "$h" "df --output=pcent $ro_root | tail -n 1 | tr -dc '0-9'")
            [ "${ro_used:-100}" -lt 85 ] || die "$h's $ro_root is ${ro_used}% full"
        done
        ro_used=$(on "$h" "df --output=pcent / | tail -n 1 | tr -dc '0-9'")
        [ "${ro_used:-100}" -lt 96 ] || die "$h's / is ${ro_used}% full"
    done
}

# ---------------------------------------------------------------------------------------------
# the spike's build

spike_ok() {
    [ -x "$DRIVER" ] && [ -x "$NODE" ] || die "build the spike's programs first: x19-lab.sh build"
    [ -z "$(git -C "$SPIKE" status --porcelain --untracked-files=no)" ] || die "$SPIKE has uncommitted changes"
}

cmd_build() {
    # the driver for europa, then the node for the oldest cpu among the hosts, one after the other
    (cd "$SPIKE" && CARGO_TARGET_DIR="$LAB/target" cargo build --release -p shoal-spike-scan --bin x19) || die "the driver did not build"
    (cd "$SPIKE" && CARGO_TARGET_DIR="$LAB/deploy" RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike-scan --bin x19-node) \
        || die "the node did not build"
}

cmd_check() {
    spike_ok
    echo "spike: $(git -C "$SPIKE" log --oneline -1)"
    echo "driver $(sha256sum "$DRIVER" | cut -c1-16), node $(sha256sum "$NODE" | cut -c1-16)"
}

# ---------------------------------------------------------------------------------------------
# E2, E1 and E4 in process on europa

# one in-process leg, its scratch directory made and emptied by the driver, removed after
inproc_leg() {
    il_leg=$1; il_round=$2; il_dir=$3; il_device=$4; shift 4
    il_out=$LAB/inproc/x19-$il_leg-r$il_round$IL_TAG.jsonl
    roots_ok
    echo "== $(date -u +%FT%TZ) $il_leg round $il_round $* -> $il_out"
    taskset -c 1-15,17-31 "$DRIVER" "$il_leg" --dir "$il_dir" --round "$il_round" --device "$il_device" $QUICKFLAG "$@" > "$il_out" \
        || die "$il_leg round $il_round failed"
    rm -rf "$il_dir"
}

cmd_inproc() {
    spike_ok
    HELD=europa
    mkdir -p "$LAB/inproc" "$(dirname "$CHANGES")"
    sudo mkdir -p /optane/x19 /hdd/x19 && sudo chown "$(id -un):$(id -gn)" /optane/x19 /hdd/x19
    changed "europa: /optane/x19 and /hdd/x19 made"
    hold
    trap 'sudo rm -rf /optane/x19 /hdd/x19; changed "europa: /optane/x19 and /hdd/x19 removed"; restore' EXIT
    trap 'exit 143' INT TERM
    [ -n "${QUICK:-}" ] && ROUNDS=1
    ir_round=$ROUND_FROM
    while [ "$ir_round" -lt $((ROUND_FROM + ROUNDS)) ]; do
        for ir_leg in $LEGS; do
            case $ir_leg in
                wide) IL_TAG=$TAG; inproc_leg wide "$ir_round" /optane/x19/wide nvme0n1 ;;
                wide256) IL_TAG=-budget256$TAG; inproc_leg wide "$ir_round" /optane/x19/wide nvme0n1 --scan-memory 256MiB ;;
                empty) IL_TAG=$TAG; inproc_leg empty "$ir_round" /optane/x19/empty nvme0n1 ;;
                filter) IL_TAG=$TAG; inproc_leg filter "$ir_round" /optane/x19/filter nvme0n1 ;;
                filter-unpaced) IL_TAG=-unpaced$TAG; inproc_leg filter "$ir_round" /optane/x19/filter nvme0n1 --unpaced ;;
                filter-hdd) IL_TAG=-hdd$TAG; inproc_leg filter "$ir_round" /hdd/x19/filter sda --hot 4 --tablet-mib 16 ;;
                *) die "no in-process leg $ir_leg" ;;
            esac
        done
        ir_round=$((ir_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every in-process round done"
}

# ---------------------------------------------------------------------------------------------
# E3 on the side cluster

# the side cluster's inventory: X18's hosts and cores, eight inline-only pools, and a pace
inventory() {
    in_pace=$1; in_path=$2
    mkdir -p "$(dirname "$in_path")"
    case $in_pace in
        paced) in_scans="" ;;
        unpaced) in_scans="scans:
  ceiling: 4GiB
  trickle: 4GiB
  device_time: 1s" ;;
    esac
    cat > "$in_path" <<YAML
# X19's side cluster on the lab, written by x19-lab.sh: the spike's ListLab schema on X18's hosts and
# cores, a node's memory 6 GiB, eight buckets each bound to an inline-only pool of its own threshold;
# the scans' pace $in_pace
name: x19
server: $NODE
ports:
  client: 12700
  peer: 12701
  control: 12702
replication_factor: 3
control_voters: 3
$in_scans
groups:
  bd795i:
    storage:
      latency: /optane/shoal-x19
    resources:
      cores: 6
      memory: 6Gi
      control_core_shared: false
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-x19
    resources:
      cores: 5
      memory: 6Gi
      control_core_shared: false
    wal_commit_delay: 2ms
tracing: Warn
user: shoal
admin: admin
pools:
  p1k: {class: ssd, redundancy: {replicas: 3}, inline: 1KiB}
  p4k: {class: ssd, redundancy: {replicas: 3}, inline: 4KiB}
  p16k: {class: ssd, redundancy: {replicas: 3}, inline: 16KiB}
  p64k: {class: ssd, redundancy: {replicas: 3}, inline: 64KiB}
  p256k: {class: ssd, redundancy: {replicas: 3}, inline: 256KiB}
  p1m: {class: ssd, redundancy: {replicas: 3}, inline: 1MiB}
  p4m: {class: ssd, redundancy: {replicas: 3}, inline: 4MiB}
  p16m: {class: ssd, redundancy: {replicas: 3}, inline: 16MiB}
buckets:
  L1k: {pool: p1k}
  L4k: {pool: p4k}
  L16k: {pool: p16k}
  L64k: {pool: p64k}
  L256k: {pool: p256k}
  L1m: {pool: p1m}
  L4m: {pool: p4m}
  L16m: {pool: p16m}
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

# one of the spike's commands, from its worktree's project, its deployments under $LAB alone
x19_cmd() {
    # shellcheck disable=SC2068
    (cd "$SPIKE/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c 12-15,28-31 "$DRIVER" "$@")
}

# every member up with the control group's three voters, then a settle for its leaders to move
settled() {
    st_tries=0
    until x19_cmd status -i "$LAB/inventories/x19.yml" 2>/dev/null | grep -Eq 'voters 3 +learners [0-9]+ +up 3 '; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 60 ] || die "the cluster was not up five minutes after its restart"
        sleep 5
    done
    sleep 30
}

# a pace written into the inventory and every node's file, each node restarted on it
pace_set() {
    inventory "$1" "$LAB/inventories/x19.yml"
    echo "== $(date -u +%FT%TZ) reconfiguring $1"
    x19_cmd reconfigure -i "$LAB/inventories/x19.yml" --force || die "the cluster did not reconfigure"
    settled
}

# the side cluster taken down, whichever way a run ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    x19_cmd destroy -i "$LAB/inventories/x19.yml" --yes
    CURRENT=
}

cmd_cluster() {
    spike_ok
    HELD="europa titan hyperion"
    mkdir -p "$LAB/cluster" "$LAB/inventories" "$(dirname "$CHANGES")"
    for h in $HELD; do
        cl_units=$(on "$h" "systemctl list-units --all --plain --no-legend 'shoal-x19*' 'shoal-*-bench*' | awk '{print \$1}' | tr '\n' ' '")
        [ -z "$cl_units" ] || die "$h runs $cl_units"
    done
    hold
    CURRENT=
    trap 'teardown; restore' EXIT
    trap 'exit 143' INT TERM
    roots_ok
    inventory paced "$LAB/inventories/x19.yml"
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster"
    CURRENT=x19
    x19_cmd bootstrap -i "$LAB/inventories/x19.yml" || die "the cluster did not bootstrap"
    x19_cmd fill -i "$LAB/inventories/x19.yml" $QUICKFLAG >> "$LAB/cluster/x19-fill.jsonl" || die "the fill failed"
    x19_cmd seal -i "$LAB/inventories/x19.yml" --filler-mib 512 >> "$LAB/cluster/x19-fill.jsonl" || die "the seal failed"
    x19_cmd restart -i "$LAB/inventories/x19.yml" || die "the cluster did not restart"
    settled
    [ -n "${QUICK:-}" ] && ROUNDS=1
    cr_round=$ROUND_FROM
    while [ "$cr_round" -lt $((ROUND_FROM + ROUNDS)) ]; do
        # paced first in odd rounds, unpaced first in even ones
        if [ $((cr_round % 2)) -eq 1 ]; then cr_paces="paced unpaced"; else cr_paces="unpaced paced"; fi
        for cr_pace in $cr_paces; do
            pace_set "$cr_pace"
            for cr_member in titan europa; do
                echo "== $(date -u +%FT%TZ) listing on $cr_member, $cr_pace, round $cr_round"
                x19_cmd list -i "$LAB/inventories/x19.yml" --member "$cr_member" --round "$cr_round" --pace "$cr_pace" \
                    --concurrency 8 $QUICKFLAG >> "$LAB/cluster/x19-list-r$cr_round.jsonl" || die "the listing on $cr_member failed"
            done
            x19_cmd list -i "$LAB/inventories/x19.yml" --member titan --round "$cr_round" --pace "$cr_pace" --buckets L16m \
                --all-tablets --concurrency 8 $QUICKFLAG >> "$LAB/cluster/x19-list-r$cr_round.jsonl" || die "the every-tablet listing failed"
        done
        cr_round=$((cr_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every listing round done"
}

# ---------------------------------------------------------------------------------------------
# a run in a unit of its own

cmd_start() {
    [ $# -ge 1 ] || die "start inproc | cluster"
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/x19-lab.sh"
    sudo systemd-run --unit=x19-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=ROUNDS="$ROUNDS" --setenv=SPIKE="$SPIKE" \
        --setenv=QUICK="${QUICK:-}" --setenv=ROUND_FROM="$ROUND_FROM" --setenv=LEGS="$LEGS" --setenv=TAG="$TAG" \
        sh -c "exec sh $LAB/run/x19-lab.sh $1 >> $LAB/run/x19-$1.log 2>&1"
    echo "started x19-lab; tail -f $LAB/run/x19-$1.log"
}

cmd_stop() {
    sp_main=$(systemctl show x19-lab -p MainPID --value)
    [ -n "$sp_main" ] && [ "$sp_main" != 0 ] || die "x19-lab is not running"
    # the script, then what it runs, so its trap puts the hosts back once they exit
    kill -TERM "$sp_main"
    for sp_child in $(pgrep -P "$sp_main"); do
        for sp_run in $sp_child $(pgrep -P "$sp_child"); do
            kill -INT "$sp_run" 2>/dev/null
        done
    done
    sp_tries=0
    while [ "$(systemctl show x19-lab -p ActiveState --value)" != inactive ]; do
        sp_tries=$((sp_tries + 1)); [ $sp_tries -lt 120 ] || die "x19-lab is still running"; sleep 5
    done
}

cmd_status() {
    systemctl show x19-lab -p ActiveState --value
    tail -n 3 "$LAB"/run/x19-*.log 2>/dev/null
}

# a run's records copied into the results: the in-process legs' run under TAG alone (the untagged ones unless it
# is set), the cluster's, and what a listed entry's fields archive as, which the driver computes with no node
cmd_fetch() {
    mkdir -p "$OUT/x19"
    # a name less its leg, round and variant is the tag it ran under, so a set never mixes builds
    for cf_file in "$LAB"/inproc/*.jsonl; do
        [ -e "$cf_file" ] || continue
        cf_tag=$(basename "$cf_file" .jsonl | sed -E 's/^x19-[a-z]+-r[0-9]+(-budget256|-unpaced|-hdd)?//')
        [ "$cf_tag" = "$TAG" ] && cp "$cf_file" "$OUT/x19/"
    done
    cp "$LAB"/cluster/*.jsonl "$OUT/x19/" 2>/dev/null
    "$DRIVER" fields > "$OUT/x19/x19-fields.jsonl" || die "the driver did not print the fields"
    ls "$OUT/x19" | wc -l
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    verify) cmd_verify ;;
    build) cmd_build ;;
    check) cmd_check ;;
    inproc) cmd_inproc ;;
    cluster) cmd_cluster ;;
    start) shift; cmd_start "$@" ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    *) die "snapshot | build | check | start inproc|cluster | status | stop | fetch | verify" ;;
esac
