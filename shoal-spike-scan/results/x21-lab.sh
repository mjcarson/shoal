#!/bin/sh
# X21 on the lab: declared order, priced (docs/src/future-work/scans/spikes.md, X21). Run from the
# repository root on europa:
#
#   sh shoal-spike-scan/results/x21-lab.sh snapshot     # every host's state, before anything
#   sh shoal-spike-scan/results/x21-lab.sh build        # the spike's driver and node, for znver1
#   sh shoal-spike-scan/results/x21-lab.sh check        # the spike's worktree clean and built
#   QUICK=1 sh shoal-spike-scan/results/x21-lab.sh start-host europa   # every in-process leg once, quickly
#   sh shoal-spike-scan/results/x21-lab.sh start-host europa          # the in-process legs on europa
#   sh shoal-spike-scan/results/x21-lab.sh start-host titan           # and on titan, at the same time
#   sh shoal-spike-scan/results/x21-lab.sh status-host titan | fetch-host titan
#   sh shoal-spike-scan/results/x21-lab.sh data         # the bench's dataset folder, once
#   sh shoal-spike-scan/results/x21-lab.sh start cluster              # the side cluster's rounds, in a unit
#   sh shoal-spike-scan/results/x21-lab.sh status | stop | fetch | verify
#
# M27's first step runs the in-process legs again on F162's index (the lab branch m27-index-lab, never merged):
#
#   LAB=target/lab/m27-index SPIKE=target/lab/m27-index/wt OUT=shoal-spike-scan/results/m27-index HDIR=/var/tmp/m27-index \
#       sh shoal-spike-scan/results/x21-lab.sh start-host europa   # and titan; then fetch-host each
#
# Item 434 traces europa's long index polls on its lab branch (m27-index-lab-i434, never merged): LEGS=trace runs
# insert256 on and off with a tracer beside each run as TRACE_PLAN says, LEGS=pin a pin's two sides in turn;
# TRACE_ROUNDS, TRACE_PLAN, PROBES, PROBE_BOUND, PIN_ROUNDS, PIN_SIDES (comma separated), PIN_LATENCY_US,
# GPU_LEVEL and LONGPOLL_NS reach the host's script where set (and SIDES, TIMED_SIDES, PAGE_ROUNDS and PAGE_LAYOUTS),
# and fetch-host copies the host's trace folder into $LAB/trace-<host>:
#
#   LEGS=trace LAB=target/lab/i434 SPIKE=target/lab/i434/wt OUT=shoal-spike-scan/results/i434 HDIR=/var/tmp/i434 \
#       sh shoal-spike-scan/results/x21-lab.sh start-host europa
#
# The build is branch x21-spike's in target/lab/x21/wt-spike (spike code, never merged): an order index in
# a declared-order table's apply and compaction, and the driver `x21`. In process, on europa and on titan:
# a cluster of one in the driver's own process (x21-host.sh, copied to the host and run in a unit there).
# On the side cluster: M23's hosts and cores with a name, ports and roots of their own, the spike's
# OrderLab schema, the index switched by a drop-in on every node's unit (SHOAL_SPIKE_ORDER), side-rounds
# in AB_ORDER, each bootstrapped fresh, both tables' inserts and mixture through `shoaladm bench`.
#
# The tmdb node, the hosts' maintenance timers and their governors are held for a run and put back on
# every way out; every change is recorded in x21-host-changes.txt (and each host's own, fetched), which
# `verify` checks against the snapshot. Never edit this file while a run's unit runs: `start` runs a copy
# of it. Never touch /, /xfs, /optane and /hdd beyond the spike's own x21 directories.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/x21}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
SPIKE=${SPIKE:-$LAB/wt-spike}
DRIVER=$LAB/deploy/release/x21
NODE=$LAB/deploy/release/x21-node
SNAP=$LAB/snap
CHANGES=$OUT/x21-host-changes.txt
DATASET=${DATASET:-$LAB/dataset}
HOSTS="europa titan hyperion"
# where a host's run lives: its driver, its script, its records and its log; another run's own keeps the last one's
HDIR=${HDIR:-/var/tmp/x21}
NODE_DROPIN=/etc/systemd/system/shoal-x21.service.d
# the cluster's side-rounds: the index off and on, ABBA twice
AB_ORDER=${AB_ORDER:-off on on off off on on off}
ROUND_FROM=${ROUND_FROM:-1}
# the driver's cpus on europa, clear of the side node's control core and shards
DRIVER_CPUS=12-15,28-31
QUICKFLAG=
[ -n "${QUICK:-}" ] && QUICKFLAG=--quick

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it; europa is here
on() {
    host=$1; shift
    if [ "$host" = europa ]; then printf '%s\n' "$*" | sh -s; else printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s; fi
}

# append a line to the record of what was changed on the hosts, its folder made first: an OUT of its own is new
changed() {
    mkdir -p "$(dirname "$CHANGES")"
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "x21-lab: $*" >&2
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
    on "$sn_host" "ls -d /xfs/shoal-x21* /xfs/x21* /optane/shoal-x21* /optane/x21* /hdd/x21* /opt/shoal-deploy/x21* $NODE_DROPIN 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
    on "$sn_host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        cat /proc/sys/net/ipv4/tcp_slow_start_after_idle; \
        cat /sys/class/drm/card*/device/power_dpm_force_performance_level 2>/dev/null" > "$sn_dir/state.txt"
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
# the hosts held for the cluster's run, and put back

hold() {
    for h in $HOSTS; do
        [ -s "$LAB/governor-$h" ] || on "$h" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" > "$LAB/governor-$h"
        on "$h" "sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
            while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do sleep 10; done; \
            sudo cpupower frequency-set -g performance > /dev/null"
        changed "$h: shoal-tmdb, e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped; governor performance (was $(cat "$LAB/governor-$h"))"
    done
}

restore() {
    for h in $HOSTS; do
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
    for h in $HOSTS; do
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
# the spike's build

spike_ok() {
    [ -x "$DRIVER" ] && [ -x "$NODE" ] || die "build the spike's programs first: x21-lab.sh build"
    [ -z "$(git -C "$SPIKE" status --porcelain --untracked-files=no)" ] || die "$SPIKE has uncommitted changes"
}

cmd_build() {
    # one build for the oldest cpu among the hosts, which every host and every leg runs
    (cd "$SPIKE" && CARGO_TARGET_DIR="$LAB/deploy" RUSTFLAGS="-C target-cpu=znver1" \
        cargo build --release -p shoal-spike-scan --bin x21 --bin x21-node) || die "the spike did not build"
}

cmd_check() {
    spike_ok
    echo "spike: $(git -C "$SPIKE" log --oneline -1)"
    echo "driver $(sha256sum "$DRIVER" | cut -c1-16), node $(sha256sum "$NODE" | cut -c1-16)"
}

# ---------------------------------------------------------------------------------------------
# the in-process legs on a host, in a unit there

# a host's layout: its scratch directories, devices, shards, the client's core and cpus, its memory
host_env() {
    case $1 in
        europa) echo "SSD=/optane/x21 HDD=/hdd/x21 DEVICE=nvme0n1 DISK=sda SHARDS=4 EXCLUDE=12,13,14,15 CLIENT=12,13,14,15 MEMORY=6GiB REST=20" ;;
        titan) echo "SSD=/xfs/x21 HDD=/hdd/x21 DEVICE=nvme0n1 DISK=sda SHARDS=2 EXCLUDE=3 CLIENT=6,7 MEMORY=4GiB REST=30" ;;
        *) die "no in-process layout for $1" ;;
    esac
}

cmd_start_host() {
    [ $# -ge 1 ] || die "start-host europa | titan"
    sh_host=$1
    spike_ok
    sh_env=$(host_env "$sh_host")
    on "$sh_host" "[ \"\$(systemctl show x21-host -p ActiveState --value)\" = inactive ] && ! systemctl is-active -q shoal-x21" \
        || die "$sh_host runs x21-host or a side node already"
    # the driver and the host's script copied there, the run's records started afresh
    on "$sh_host" "mkdir -p $HDIR && rm -rf $HDIR/runs $HDIR/trace"
    # item 434: and the probe's source, which a trace leg builds there
    if [ "$sh_host" = europa ]; then
        cp "$DRIVER" "$HDIR/x21" && cp "$REPO/shoal-spike-scan/results/x21-host.sh" "$HDIR/host.sh" \
            && cp "$REPO/shoal-spike-scan/results/i434/probe.c" "$HDIR/probe.c"
    else
        scp -q "$DRIVER" "$sh_host:$HDIR/x21" && scp -q "$REPO/shoal-spike-scan/results/x21-host.sh" "$sh_host:$HDIR/host.sh" \
            && scp -q "$REPO/shoal-spike-scan/results/i434/probe.c" "$sh_host:$HDIR/probe.c"
    fi || die "the spike's driver did not reach $sh_host"
    on "$sh_host" "sha256sum $HDIR/x21 | cut -c1-16" > "$LAB/driver-$sh_host.sha"
    # shellcheck disable=SC2086
    sh_legs=$(echo "${LEGS:-writes mixes timed pages}" | tr ' ' ',')
    # item 434: the trace and pin legs' settings, each only where it is set, a list's spaces as commas
    sh_extra=$(for sh_name in TRACE_ROUNDS TRACE_PLAN PROBES PROBE_BOUND PIN_ROUNDS PIN_SIDES PIN_LATENCY_US GPU_LEVEL \
        LONGPOLL_NS SIDES TIMED_SIDES PAGE_ROUNDS PAGE_LAYOUTS PAGE_ARMS PAGE_SKIP_CHECK; do
        eval "sh_value=\${$sh_name:-}"
        [ -n "$sh_value" ] && printf '%s=%s ' "$sh_name" "$(echo "$sh_value" | tr ' ' ',')"
    done)
    sh_setenv=$(for kv in $sh_env DIR=$HDIR QUICK=${QUICK:-} LEGS=$sh_legs $sh_extra; do printf -- '--setenv=%s ' "$kv"; done)
    on "$sh_host" "sudo systemd-run --unit=x21-host --collect -p User=\$(id -un) -p Group=\$(id -gn) \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        $sh_setenv sh -c 'exec sh $HDIR/host.sh >> $HDIR/host.log 2>&1'" || die "x21-host did not start on $sh_host"
    changed "$sh_host: x21-host started ($sh_env)"
    echo "started x21-host on $sh_host; $0 status-host $sh_host"
}

cmd_status_host() {
    on "$1" "systemctl show x21-host -p ActiveState --value; tail -n 3 $HDIR/host.log 2>/dev/null; ls $HDIR/runs 2>/dev/null | wc -l"
}

cmd_stop_host() {
    # the unit's script, then what it runs, so its trap puts the host back once they exit
    on "$1" "pid=\$(systemctl show x21-host -p MainPID --value); [ -n \"\$pid\" ] && [ \"\$pid\" != 0 ] && sudo kill -TERM \$pid; \
        for child in \$(pgrep -P \$pid); do sudo kill -INT \$child; done"
}

# a host's records, its host's changes and its log copied into the results under the host's name
cmd_fetch_host() {
    fh_host=$1
    fh_out=$OUT/x21/$fh_host
    mkdir -p "$fh_out"
    if [ "$fh_host" = europa ]; then
        cp "$HDIR"/runs/*.jsonl "$HDIR/host-changes.txt" "$HDIR/host.log" "$fh_out/"
    else
        scp -q "$fh_host:$HDIR/runs/*.jsonl" "$fh_host:$HDIR/host-changes.txt" "$fh_host:$HDIR/host.log" "$fh_out/"
    fi || die "the records did not come back from $fh_host"
    cp "$LAB/driver-$fh_host.sha" "$fh_out/driver.sha" 2>/dev/null
    # item 434: a trace leg's folder, kept under the lab and never in the results, whose report keeps what it found
    if on "$fh_host" "[ -d $HDIR/trace ]"; then
        mkdir -p "$LAB/trace-$fh_host"
        if [ "$fh_host" = europa ]; then
            cp -r "$HDIR/trace/." "$LAB/trace-$fh_host/"
        else
            scp -q -r "$fh_host:$HDIR/trace/." "$LAB/trace-$fh_host/"
        fi || die "the trace folder did not come back from $fh_host"
    fi
    ls "$fh_out" | wc -l
}

# ---------------------------------------------------------------------------------------------
# the side cluster's rounds

# the bench's dataset folder: twenty thousand sensors of 64 days, both tables, day-major
cmd_data() {
    spike_ok
    "$DRIVER" data --out "$DATASET" --sensors 20000 --days 64 || die "the dataset was not written"
    ls -la "$DATASET"
}

# the side cluster's inventory: M23's hosts and cores
inventory() {
    in_path=$1
    mkdir -p "$(dirname "$in_path")"
    cat > "$in_path" <<YAML
# X21's side cluster on the lab, written by x21-lab.sh: the spike's OrderLab schema on M23's hosts and
# cores, a node's memory 6 GiB, every setting the product's default
name: x21
server: $NODE
ports:
  client: 12850
  peer: 12851
  control: 12852
replication_factor: 3
control_voters: 3
groups:
  bd795i:
    storage:
      latency: /optane/shoal-x21
    resources:
      cores: 6
      memory: 6Gi
      control_core_shared: false
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-x21
    resources:
      cores: 5
      memory: 6Gi
      control_core_shared: false
    wal_commit_delay: 2ms
tracing: Warn
user: shoal
admin: admin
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

# one of the spike's admin commands, from its worktree's project, its deployments under $LAB alone
x21_cmd() {
    # shellcheck disable=SC2068
    (cd "$SPIKE/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c $DRIVER_CPUS "$DRIVER" "$@")
}

# the side's switch on every host, in a drop-in its node's unit reads at its first start
node_env_set() {
    mkdir -p "$LAB/run"
    printf '[Service]\nEnvironment=SHOAL_SPIKE_ORDER=%s\n' "$1" > "$LAB/run/x21-env.conf"
    for ne_host in $HOSTS; do
        if [ "$ne_host" = europa ]; then
            sudo mkdir -p "$NODE_DROPIN" && sudo cp "$LAB/run/x21-env.conf" "$NODE_DROPIN/x21-env.conf" && sudo systemctl daemon-reload
        else
            ssh -o BatchMode=yes "$ne_host" "sudo mkdir -p $NODE_DROPIN && sudo tee $NODE_DROPIN/x21-env.conf > /dev/null && sudo systemctl daemon-reload" < "$LAB/run/x21-env.conf"
        fi || die "$ne_host's drop-in could not be written"
    done
    NODE_ENV_SET=1
    changed "every host: $NODE_DROPIN/x21-env.conf with SHOAL_SPIKE_ORDER=$1"
}

# the drop-in gone from every host, whichever way a round ends
node_env_gone() {
    [ -n "${NODE_ENV_SET:-}" ] || return 0
    for ne_host in $HOSTS; do
        on "$ne_host" "sudo rm -rf $NODE_DROPIN && sudo systemctl daemon-reload"
    done
    NODE_ENV_SET=
    changed "every host: $NODE_DROPIN removed"
}

# the side cluster taken down, whichever way a round ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    x21_cmd destroy -i "$LAB/inventories/x21.yml" --yes
    CURRENT=
}

# one run of the bench against the side cluster, attached, into a capture of its own
capture() {
    cp_label=$1; shift
    cp_out=$LAB/captures/$cp_label
    [ -z "${OVERWRITE:-}" ] && [ -e "$cp_out" ] && die "$cp_out is there already: another LAB, or OVERWRITE=1 to take it again"
    roots_ok
    echo "== $(date -u +%FT%TZ) $cp_label"
    # shellcheck disable=SC2068
    x21_cmd bench run -i "$LAB/inventories/x21.yml" --dataset "$DATASET" "$@" --basic --label "$cp_label" --out "$cp_out" \
        ${OVERWRITE:+--overwrite} || die "the capture $cp_label failed"
}

# a side-round: the cluster bootstrapped fresh under its side's switch, both tables preloaded, each
# table's inserts and mixture warmed past the 970 EVO's change of flush and measured, every node's
# figures kept, and the cluster destroyed
cluster_round() {
    cr_round=$1; cr_side=$2
    cr_prefix=x21-r$cr_round-$cr_side
    node_env_set "$cr_side"
    inventory "$LAB/inventories/x21.yml"
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster, the index $cr_side"
    CURRENT=x21
    cr_since=$(date -u '+%Y-%m-%d %H:%M:%S')
    x21_cmd bootstrap -i "$LAB/inventories/x21.yml" || die "the cluster did not bootstrap"
    if [ -n "${QUICK:-}" ]; then
        cr_times="--duration 10 --warmup 5"
        cr_preload="--preload 0% --preload-file Placed=20000 --preload-file Ordered=20000 --preload-file Filler=0%"
    else
        cr_times="--duration 30 --warmup 100"
        cr_preload="--preload 0% --preload-file Placed=200000 --preload-file Ordered=200000 --preload-file Filler=0%"
    fi
    # shellcheck disable=SC2086
    capture "$cr_prefix-load" --attach --yes-write $cr_preload --workloads read100 --bundles 1 --tables Ordered:1 \
        --duration 5 --warmup 1 --runs 1
    # the tables' order turned by the round
    if [ $((cr_round % 2)) -eq 1 ]; then cr_tables="Placed Ordered"; else cr_tables="Ordered Placed"; fi
    for cr_table in $cr_tables; do
        # shellcheck disable=SC2086
        capture "$cr_prefix-$cr_table" --attach --yes-write --preloaded $cr_preload --workloads insert100,rw50 --bundles 1 --tables "$cr_table:1" \
            --on-exhaust wrap $cr_times --runs 1
    done
    # every node's figures and its own switch, read from its journal and its environment
    for cr_host in $HOSTS; do
        on "$cr_host" "sudo journalctl -u shoal-x21 --since '$cr_since' --no-pager -o cat | grep 'X21 figures' | tail -n 1" \
            > "$LAB/cluster/$cr_prefix-figures-$cr_host.txt"
        on "$cr_host" 'pid=$(pgrep -f "[x]21-node" | head -1); sudo cat /proc/$pid/environ | tr "\0" "\n" | grep "^SHOAL_SPIKE"' \
            > "$LAB/cluster/$cr_prefix-env-$cr_host.txt"
    done
    teardown
    node_env_gone
}

cmd_cluster() {
    spike_ok
    [ -e "$DATASET/Ordered.jsonl" ] || die "write the dataset first: x21-lab.sh data"
    mkdir -p "$LAB/cluster" "$LAB/captures" "$LAB/inventories" "$(dirname "$CHANGES")"
    for h in $HOSTS; do
        cl_units=$(on "$h" "systemctl list-units --all --plain --no-legend 'shoal-x21*' 'shoal-*-bench*' 'x21-host*' | awk '{print \$1}' | tr '\n' ' '")
        [ -z "$cl_units" ] || die "$h runs $cl_units"
    done
    hold
    CURRENT=
    trap 'teardown; node_env_gone; restore' EXIT
    trap 'exit 143' INT TERM
    roots_ok
    [ -n "${QUICK:-}" ] && AB_ORDER="off on"
    cr_round=$ROUND_FROM
    # shellcheck disable=SC2086
    set -- $AB_ORDER
    shift $((ROUND_FROM - 1))
    for cr_side in "$@"; do
        cluster_round "$cr_round" "$cr_side"
        cr_round=$((cr_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every side-round done"
}

# ---------------------------------------------------------------------------------------------
# a run in a unit of its own

cmd_start() {
    [ "${1:-}" = cluster ] || die "start cluster"
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/x21-lab.sh"
    sudo systemd-run --unit=x21-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=SPIKE="$SPIKE" --setenv=DATASET="$DATASET" \
        --setenv=QUICK="${QUICK:-}" --setenv=ROUND_FROM="$ROUND_FROM" --setenv=AB_ORDER="$AB_ORDER" \
        --setenv=OVERWRITE="${OVERWRITE:-}" \
        sh -c "exec sh $LAB/run/x21-lab.sh cluster >> $LAB/run/x21-cluster.log 2>&1"
    echo "started x21-lab; tail -f $LAB/run/x21-cluster.log"
}

cmd_stop() {
    sp_main=$(systemctl show x21-lab -p MainPID --value)
    [ -n "$sp_main" ] && [ "$sp_main" != 0 ] || die "x21-lab is not running"
    # the script, then what it runs, so its trap puts the hosts back once they exit
    kill -TERM "$sp_main"
    for sp_child in $(pgrep -P "$sp_main"); do
        for sp_run in $sp_child $(pgrep -P "$sp_child"); do
            kill -INT "$sp_run" 2>/dev/null
        done
    done
    sp_tries=0
    while [ "$(systemctl show x21-lab -p ActiveState --value)" != inactive ]; do
        sp_tries=$((sp_tries + 1)); [ $sp_tries -lt 120 ] || die "x21-lab is still running"; sleep 5
        # a bench mid-preload takes no interrupt: a TERM after half a minute ends it, and the trap runs
        if [ $sp_tries -eq 6 ]; then
            for sp_child in $(pgrep -P "$sp_main"); do kill -TERM "$sp_child" 2>/dev/null; done
        fi
    done
}

cmd_status() {
    systemctl show x21-lab -p ActiveState --value
    tail -n 3 "$LAB"/run/x21-cluster.log 2>/dev/null
}

# the cluster's records into the results: each capture's results and every node's figures
cmd_fetch() {
    mkdir -p "$OUT/x21/cluster"
    cp "$LAB"/cluster/*.txt "$OUT/x21/cluster/" 2>/dev/null
    # each capture slimmed to what the report reads, since a whole one is ten megabytes of series
    python3 -I "$REPO/shoal-spike-scan/results/x21-report.py" slim "$LAB/captures" "$OUT/x21/cluster" || die "the captures were not slimmed"
    du -sh "$OUT/x21/cluster"
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    verify) cmd_verify ;;
    build) cmd_build ;;
    check) cmd_check ;;
    data) cmd_data ;;
    start-host) shift; cmd_start_host "$@" ;;
    status-host) shift; cmd_status_host "$@" ;;
    stop-host) shift; cmd_stop_host "$@" ;;
    fetch-host) shift; cmd_fetch_host "$@" ;;
    cluster) cmd_cluster ;;
    start) shift; cmd_start "$@" ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    *) die "snapshot | build | check | data | start-host <h> | status-host <h> | fetch-host <h> | start cluster | status | stop | fetch | verify" ;;
esac
