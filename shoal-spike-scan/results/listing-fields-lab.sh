#!/bin/sh
# F155 on the lab: X19's listing of buckets of inline objects again, each walked whole and of fields alone on
# one build (docs/src/features/listing-fields-apart.md). Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/listing-fields-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-scan/results/listing-fields-lab.sh build      # the leg's driver (native) and node (znver1)
#   sh shoal-spike-scan/results/listing-fields-lab.sh check      # the lab worktree clean and built
#   QUICK=1 sh shoal-spike-scan/results/listing-fields-lab.sh start   # one round, a tenth of each bucket
#   sh shoal-spike-scan/results/listing-fields-lab.sh start           # four rounds, in a unit
#   sh shoal-spike-scan/results/listing-fields-lab.sh status | stop | fetch | verify
#
# The build is branch listing-fields-lab in target/lab/listing-fields/wt (spike code, never merged): F155 with
# X19's listing driver and schema carried over, its walk asking for fields alone when told. The side cluster is
# X19's, named `lf` with ports and roots of its own: X18's hosts and cores, eight buckets each bound to an
# inline-only pool, of which L1k (262,144 objects), L16k (262,144, sixty-four a tablet) and L64k (16,384) are
# filled. Each round lists every bucket on titan and on europa whole and of fields alone, the order alternating
# by round, at the product's pace.
#
# The tmdb node, the hosts' maintenance timers and their governors are held for a run and put back on every way
# out; every change is recorded in listing-fields-host-changes.txt, which `verify` checks against the snapshot.
# Never edit this file while a run's unit runs: `start` runs a copy of it. Never touch /, /xfs and /optane beyond
# the leg's own shoal-lf directories, which the cluster makes and its destroy removes.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/listing-fields}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/listing-fields}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
SPIKE=${SPIKE:-$LAB/wt}
DRIVER=$LAB/target/release/listing-fields
NODE=$LAB/deploy/release/listing-fields-node
SNAP=$LAB/snap
CHANGES=$OUT/listing-fields-host-changes.txt
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
BUCKETS=${BUCKETS:-L1k,L16k,L64k}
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
    echo "listing-fields-lab: $*" >&2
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
    on "$sn_host" "ls -d /xfs/shoal-lf* /optane/shoal-lf* /opt/shoal-deploy/lf* 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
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
        case $h in europa) ro_roots="/optane" ;; *) ro_roots="/xfs" ;; esac
        for ro_root in $ro_roots; do
            ro_used=$(on "$h" "df --output=pcent $ro_root | tail -n 1 | tr -dc '0-9'")
            [ "${ro_used:-100}" -lt 85 ] || die "$h's $ro_root is ${ro_used}% full"
        done
        ro_used=$(on "$h" "df --output=pcent / | tail -n 1 | tr -dc '0-9'")
        [ "${ro_used:-100}" -lt 96 ] || die "$h's / is ${ro_used}% full"
    done
}

# ---------------------------------------------------------------------------------------------
# the leg's build

spike_ok() {
    [ -x "$DRIVER" ] && [ -x "$NODE" ] || die "build the leg's programs first: listing-fields-lab.sh build"
    [ -z "$(git -C "$SPIKE" status --porcelain --untracked-files=no)" ] || die "$SPIKE has uncommitted changes"
}

cmd_build() {
    # the driver for europa, then the node for the oldest cpu among the hosts, one after the other
    (cd "$SPIKE" && CARGO_TARGET_DIR="$LAB/target" cargo build --release -p shoal-spike-scan --bin listing-fields) || die "the driver did not build"
    (cd "$SPIKE" && CARGO_TARGET_DIR="$LAB/deploy" RUSTFLAGS="-C target-cpu=znver1" cargo build --release -p shoal-spike-scan --bin listing-fields-node) \
        || die "the node did not build"
}

cmd_check() {
    spike_ok
    echo "build: $(git -C "$SPIKE" log --oneline -1)"
    echo "driver $(sha256sum "$DRIVER" | cut -c1-16), node $(sha256sum "$NODE" | cut -c1-16)"
}

# ---------------------------------------------------------------------------------------------
# the listing on the side cluster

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
# F155's side cluster on the lab, written by listing-fields-lab.sh: X19's ListLab schema on X18's hosts and
# cores, a node's memory 6 GiB, eight buckets each bound to an inline-only pool of its own threshold;
# the scans' pace $in_pace
name: lf
server: $NODE
ports:
  client: 12720
  peer: 12721
  control: 12722
replication_factor: 3
control_voters: 3
$in_scans
groups:
  bd795i:
    storage:
      latency: /optane/shoal-lf
    resources:
      cores: 6
      memory: 6Gi
      control_core_shared: false
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-lf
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

# one of the leg's commands, from its worktree's project, its deployments under $LAB alone
lf_cmd() {
    # shellcheck disable=SC2068
    (cd "$SPIKE/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c 12-15,28-31 "$DRIVER" "$@")
}

# every member up with the control group's three voters, then a settle for its leaders to move
settled() {
    st_tries=0
    until lf_cmd status -i "$LAB/inventories/lf.yml" 2>/dev/null | grep -Eq 'voters 3 +learners [0-9]+ +up 3 '; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 60 ] || die "the cluster was not up five minutes after its restart"
        sleep 5
    done
    sleep 30
}

# the side cluster taken down, whichever way a run ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    lf_cmd destroy -i "$LAB/inventories/lf.yml" --yes
    CURRENT=
}

# one member's listing of every bucket, whole or of fields alone
listing() {
    li_member=$1; li_round=$2; li_mode=$3
    li_flag=
    [ "$li_mode" = fields ] && li_flag=--fields
    echo "== $(date -u +%FT%TZ) listing on $li_member, $li_mode, round $li_round"
    # shellcheck disable=SC2086
    lf_cmd list -i "$LAB/inventories/lf.yml" --member "$li_member" --round "$li_round" --pace paced --buckets "$BUCKETS" \
        --concurrency 8 --deadline-s 900 $li_flag $QUICKFLAG >> "$LAB/cluster/lf-list-r$li_round.jsonl" \
        || die "the $li_mode listing on $li_member failed"
}

cmd_cluster() {
    spike_ok
    HELD="europa titan hyperion"
    mkdir -p "$LAB/cluster" "$LAB/inventories" "$(dirname "$CHANGES")"
    for h in $HELD; do
        cl_units=$(on "$h" "systemctl list-units --all --plain --no-legend 'shoal-lf*' 'shoal-*-bench*' | awk '{print \$1}' | tr '\n' ' '")
        [ -z "$cl_units" ] || die "$h runs $cl_units"
    done
    hold
    CURRENT=
    trap 'teardown; restore' EXIT
    trap 'exit 143' INT TERM
    roots_ok
    inventory paced "$LAB/inventories/lf.yml"
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster"
    CURRENT=lf
    lf_cmd bootstrap -i "$LAB/inventories/lf.yml" || die "the cluster did not bootstrap"
    lf_cmd fill -i "$LAB/inventories/lf.yml" --buckets "$BUCKETS" $QUICKFLAG >> "$LAB/cluster/lf-fill.jsonl" || die "the fill failed"
    lf_cmd seal -i "$LAB/inventories/lf.yml" --filler-mib 512 >> "$LAB/cluster/lf-fill.jsonl" || die "the seal failed"
    lf_cmd restart -i "$LAB/inventories/lf.yml" || die "the cluster did not restart"
    settled
    [ -n "${QUICK:-}" ] && ROUNDS=1
    cr_round=$ROUND_FROM
    while [ "$cr_round" -lt $((ROUND_FROM + ROUNDS)) ]; do
        # whole first in odd rounds, fields alone first in even ones
        if [ $((cr_round % 2)) -eq 1 ]; then cr_modes="whole fields"; else cr_modes="fields whole"; fi
        for cr_member in titan europa; do
            for cr_mode in $cr_modes; do
                listing "$cr_member" "$cr_round" "$cr_mode"
            done
        done
        cr_round=$((cr_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every listing round done"
}

# ---------------------------------------------------------------------------------------------
# a run in a unit of its own

cmd_start() {
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/listing-fields-lab.sh"
    sudo systemd-run --unit=listing-fields-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=ROUNDS="$ROUNDS" --setenv=SPIKE="$SPIKE" \
        --setenv=QUICK="${QUICK:-}" --setenv=ROUND_FROM="$ROUND_FROM" --setenv=BUCKETS="$BUCKETS" \
        sh -c "exec sh $LAB/run/listing-fields-lab.sh cluster >> $LAB/run/listing-fields-cluster.log 2>&1"
    echo "started listing-fields-lab; tail -f $LAB/run/listing-fields-cluster.log"
}

cmd_stop() {
    sp_main=$(systemctl show listing-fields-lab -p MainPID --value)
    [ -n "$sp_main" ] && [ "$sp_main" != 0 ] || die "listing-fields-lab is not running"
    # the script, then what it runs, so its trap puts the hosts back once they exit
    kill -TERM "$sp_main"
    for sp_child in $(pgrep -P "$sp_main"); do
        for sp_run in $sp_child $(pgrep -P "$sp_child"); do
            kill -INT "$sp_run" 2>/dev/null
        done
    done
    sp_tries=0
    while [ "$(systemctl show listing-fields-lab -p ActiveState --value)" != inactive ]; do
        sp_tries=$((sp_tries + 1)); [ $sp_tries -lt 120 ] || die "listing-fields-lab is still running"; sleep 5
    done
}

cmd_status() {
    systemctl show listing-fields-lab -p ActiveState --value
    tail -n 3 "$LAB"/run/listing-fields-*.log 2>/dev/null
}

# a run's records copied into the results, with what a listed entry's fields archive as
cmd_fetch() {
    mkdir -p "$OUT"
    cp "$LAB"/cluster/*.jsonl "$OUT/" 2>/dev/null
    "$DRIVER" fields > "$OUT/lf-fields.jsonl" || die "the driver did not print the fields"
    ls "$OUT" | wc -l
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    verify) cmd_verify ;;
    build) cmd_build ;;
    check) cmd_check ;;
    cluster) cmd_cluster ;;
    start) cmd_start ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    *) die "snapshot | build | check | start | status | stop | fetch | verify" ;;
esac
