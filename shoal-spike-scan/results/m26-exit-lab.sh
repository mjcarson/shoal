#!/bin/sh
# M26's exit on the lab: the reference cell beside a listing of a bucket of inline objects and of one of striped
# objects, and each listing alone, on a side cluster `m26` of the lab's three hosts
# (docs/src/future-work/scans/m26-exit.md). Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/m26-exit-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-scan/results/m26-exit-lab.sh build      # the exit's node and admin program, znver1, in its worktree
#   sh shoal-spike-scan/results/m26-exit-lab.sh data       # the dataset folder: the rounds' cell linked, two buckets described
#   sh shoal-spike-scan/results/m26-exit-lab.sh check      # the worktree clean and built, the dataset there
#   QUICK=1 sh shoal-spike-scan/results/m26-exit-lab.sh start   # one round, short arms, a tenth of each bucket
#   sh shoal-spike-scan/results/m26-exit-lab.sh start           # ROUNDS rounds, in a unit refusing a manual stop
#   sh shoal-spike-scan/results/m26-exit-lab.sh status | stop | fetch | verify
#
# The build is a worktree at the commit (BUILD, $LAB/wt unless set), its glommio a link beside it, its programs
# `m26-node` and `m26` (shoal-spike-scan's ListLab: the scans spikes' cell beside two buckets) built for the Zen1
# hosts into its own target/deploy. The side cluster is M23's hosts and cores at NODE_MEMORY a node, every scan
# setting the product's default, with a pool device a host made under the SSD's mount for the run and removed after
# it. Inline is bound to a pool of three copies holding objects up to 16 KiB inline, Striped to one of three copies
# on the pool devices holding none inline.
#
# A round, each on a cluster bootstrapped fresh:
#   - load: the cell's first 100,000 rows and every described object of both buckets put, a few seconds of reads
#     and one short arm listing each bucket, which is where the objects are put;
#   - every node restarted and settled, so every row starts from its archives;
#   - inline: the cell (rw50, warmed 100 s past the 970 EVOs' change of flush, item 351) alone and beside a
#     listing of Inline asked at 30 s, cut at its marks;
#   - striped: the same beside a listing of Striped;
#   - alone: each bucket listed whole back to back for LIST_SECS, nothing beside it.
# The tmdb node, the maintenance timers and the governors are held for a run and put back on every way out; every
# change is recorded in m26-exit-host-changes.txt, which `verify` checks against the snapshot. Never edit this file
# while its unit runs: `start` runs a copy of it.

set -u

REPO=$(pwd)
LAB=${LAB:-$REPO/target/lab/m26-exit}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/m26-exit}
BUILD=${BUILD:-$LAB/wt}
SNAP=$LAB/snap
CHANGES=$OUT/m26-exit-host-changes.txt
HOSTS="europa titan hyperion"
# the rounds' cell, M23's own, linked into the exit's folder beside the buckets' descriptions
CELL_DATASET=${CELL_DATASET:-$REPO/target/lab/m23/dataset}
DATASET=${DATASET:-$LAB/dataset}
NODE_MEMORY=${NODE_MEMORY:-6Gi}
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
# the buckets: how many objects each describes, and their sizes
INLINE_OBJECTS=${INLINE_OBJECTS:-262144}
INLINE_SIZE=${INLINE_SIZE:-16KiB}
STRIPED_OBJECTS=${STRIPED_OBJECTS:-262144}
STRIPED_SIZE=${STRIPED_SIZE:-64KiB}
DRIVER_CPUS=12-15,28-31
EVENT_TIMEOUT=${EVENT_TIMEOUT:-1200}
LIST_SECS=${LIST_SECS:-120}
SETTLE=30
# every capture after the load attached to its rows, which it reads the keys of, and puts no object: the load put them
LATER="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Inline=0% --preload-file Striped=0%"
# the load: the cell's first rows, every described object, a few seconds of reads and a listing of each bucket
LOAD_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Inline=100% --preload-file Striped=100%"
LOAD="--workloads read100 --bundles 1 --tables Cell:1 --list-buckets Inline,Striped --concurrency 64 --duration 5 \
--warmup 1 --runs 1"
COMMON="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--event-at 30 --event-timeout $EVENT_TIMEOUT --runs 1"
TIMES="--duration 60 --warmup 100"
ALONE="--preloaded --list-buckets Inline,Striped --runs 1"
if [ -n "${QUICK:-}" ]; then
    INLINE_OBJECTS=${QUICK_INLINE:-26214}
    STRIPED_OBJECTS=${QUICK_STRIPED:-26214}
    TIMES="--duration 15 --warmup 5"
    LIST_SECS=20
fi

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it; europa is here
on() {
    host=$1; shift
    if [ "$host" = europa ]; then printf '%s\n' "$*" | sh -s; else printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s; fi
}

# append a line to the record of what was changed on the hosts
changed() {
    mkdir -p "$(dirname "$CHANGES")"
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "m26-exit-lab: $*" >&2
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
    on "$sn_host" "ls -d /xfs/shoal-m26* /optane/shoal-m26* /opt/shoal-deploy/m26* 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
    on "$sn_host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        cat /proc/sys/net/ipv4/tcp_slow_start_after_idle" > "$sn_dir/state.txt"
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

# every root the cluster writes has room, and no host's own root, titan's syslog's, is near full
roots_ok() {
    for h in $HOSTS; do
        case $h in europa) ro_root=/optane ;; *) ro_root=/xfs ;; esac
        ro_used=$(on "$h" "df --output=pcent $ro_root | tail -n 1 | tr -dc '0-9'")
        [ "${ro_used:-100}" -lt 85 ] || die "$h's $ro_root is ${ro_used}% full"
        ro_used=$(on "$h" "df --output=pcent / | tail -n 1 | tr -dc '0-9'")
        [ "${ro_used:-100}" -lt 96 ] || die "$h's / is ${ro_used}% full"
    done
}

# no side cluster, and no cluster the bench made, is left running on any host
no_bench_cluster() {
    for nb_host in $HOSTS; do
        nb_units=$(on "$nb_host" "systemctl list-units --all --plain --no-legend 'shoal-*-bench*' 'shoal-m2*' 'shoal-x1*' 'shoal-lf*' 'shoal-o151mix*' | awk '{print \$1}' | tr '\n' ' '")
        [ -z "$nb_units" ] || die "$nb_host runs ${nb_units}of a side cluster or the bench's: take it down first"
    done
}

# the pool's device directory on every host, made for the run, owned by the node's user; one there already is refused
pool_dir() {
    case $1 in europa) echo /optane/shoal-m26-pool ;; *) echo /xfs/shoal-m26-pool ;; esac
}
POOLS_MADE=""
pools_setup() {
    for ps_host in $HOSTS; do
        ps_pool=$(pool_dir "$ps_host")
        on "$ps_host" "[ ! -e $ps_pool ]" || die "$ps_host has $ps_pool already"
        on "$ps_host" "sudo install -d -o shoal -g shoal -m 0750 $ps_pool" || die "$ps_pool could not be made on $ps_host"
        POOLS_MADE="$POOLS_MADE $ps_host"
        changed "$ps_host: $ps_pool made for M26's exit, owned by shoal"
    done
}

# and removed once the run is done, on every way out: destroy emptied it, so only an empty directory goes
pools_clean() {
    for pc_host in $POOLS_MADE; do
        pc_pool=$(pool_dir "$pc_host")
        if on "$pc_host" "sudo rmdir $pc_pool"; then
            changed "$pc_host: $pc_pool removed"
        else
            changed "$pc_host: $pc_pool left, not empty"
        fi
    done
    POOLS_MADE=""
}

# ---------------------------------------------------------------------------------------------
# the exit's build, its cluster and its runs

build_ok() {
    [ -x "$BUILD/target/deploy/release/m26-node" ] && [ -x "$BUILD/target/deploy/release/m26" ] \
        || die "build the exit's programs in $BUILD first (\`build\`)"
    [ -z "$(git -C "$BUILD" status --porcelain --untracked-files=no)" ] || die "$BUILD has uncommitted changes"
}

# the exit's programs built for the Zen1 hosts in its worktree, from its own target dir
cmd_build() {
    [ -d "$BUILD" ] || die "no worktree at $BUILD: \`git worktree add --detach $BUILD <commit>\` beside a glommio link at $(dirname "$BUILD")/glommio"
    [ -e "$(dirname "$BUILD")/glommio" ] || die "no glommio at $(dirname "$BUILD")/glommio: link it to the repository's sibling checkout"
    (cd "$BUILD" && CARGO_TARGET_DIR="$BUILD/target/deploy" RUSTFLAGS="-C target-cpu=znver1" \
        cargo build -q --release -p shoal-spike-scan --bin m26-node --bin m26) || die "the build failed"
    sha256sum "$BUILD/target/deploy/release/m26-node" "$BUILD/target/deploy/release/m26"
}

# the dataset folder: the rounds' cell linked, never copied, and each bucket described
cmd_data() {
    [ -s "$CELL_DATASET/Cell.jsonl" ] || die "no cell at $CELL_DATASET: m23-lab.sh's \`data\` writes it"
    mkdir -p "$DATASET"
    ln -f "$CELL_DATASET/Cell.jsonl" "$DATASET/Cell.jsonl" || die "Cell.jsonl could not be linked: put DATASET on its filesystem"
    cat > "$DATASET/Inline.yaml" <<YAML
# M26's exit's bucket of inline objects, described rather than kept, every path and byte derived from an object's index
objects: $INLINE_OBJECTS
sizes: {fixed: $INLINE_SIZE}
seed: 2611
generator: splitmix64-ctr/1
YAML
    cat > "$DATASET/Striped.yaml" <<YAML
# M26's exit's bucket of striped objects, described rather than kept, every path and byte derived from an object's index
objects: $STRIPED_OBJECTS
sizes: {fixed: $STRIPED_SIZE}
seed: 2612
generator: splitmix64-ctr/1
YAML
    printf '`Cell.jsonl` is `%s/Cell.jsonl`, linked by m26-exit-lab.sh; `Inline.yaml` and `Striped.yaml` describe %s objects of %s and %s of %s.\n' \
        "$CELL_DATASET" "$INLINE_OBJECTS" "$INLINE_SIZE" "$STRIPED_OBJECTS" "$STRIPED_SIZE" > "$DATASET/README.md"
    cat "$DATASET/README.md"
}

cmd_check() {
    build_ok
    echo "build: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/m26-node" | cut -c1-16)"
    for ck_file in Cell.jsonl Inline.yaml Striped.yaml; do
        [ -s "$DATASET/$ck_file" ] || die "no $ck_file in $DATASET: \`data\` writes it"
    done
    echo "dataset: $DATASET"
    no_bench_cluster
    roots_ok
}

# the side cluster's inventory: M23's hosts and cores, a pool device a host, both buckets bound
inventory() {
    in_path=$1
    mkdir -p "$(dirname "$in_path")"
    cat > "$in_path" <<YAML
# M26's exit's side cluster on the lab, written by m26-exit-lab.sh: ListLab on M23's hosts and cores, a node's
# memory $NODE_MEMORY, every scan setting the product's default; Inline held inline, Striped on a pool device a host
name: m26
server: $BUILD/target/deploy/release/m26-node
ports:
  client: 12730
  peer: 12731
  control: 12732
replication_factor: 3
control_voters: 3
groups:
  bd795i:
    storage:
      latency: /optane/shoal-m26
    resources:
      cores: 6
      memory: $NODE_MEMORY
      control_core_shared: false
      object_cpus: [16]
    devices:
      - {path: $(pool_dir europa), class: ssd}
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-m26
    resources:
      cores: 5
      memory: $NODE_MEMORY
      control_core_shared: false
      object_cpus: [1]
    devices:
      - {path: $(pool_dir titan), class: ssd}
    wal_commit_delay: 2ms
tracing: Warn
user: shoal
admin: admin
pools:
  held: {class: ssd, redundancy: {replicas: 3}, inline: 16KiB}
  fast: {class: ssd, redundancy: {replicas: 3}, failure_domain: host, inline: 0}
buckets:
  Inline: {pool: held}
  Striped: {pool: fast}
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

# one of the exit's admin commands, from its worktree's project, its deployments under $LAB alone
m26_cmd() {
    # shellcheck disable=SC2068
    (cd "$BUILD/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c $DRIVER_CPUS "$BUILD/target/deploy/release/m26" "$@")
}

# one run of the cluster, driven by the exit's admin program from its worktree, which the bench refuses to
# measure if it is dirty
capture() {
    cp_label=$1; cp_flags=$2; cp_preload=$3
    cp_out=$LAB/captures/$cp_label
    [ -z "${OVERWRITE:-}" ] && [ -e "$cp_out" ] && die "$cp_out is there already: another LAB, or OVERWRITE=1 to take it again"
    roots_ok
    echo "== $(date -u +%FT%TZ) $cp_label ($(git -C "$BUILD" rev-parse --short HEAD))"
    # shellcheck disable=SC2086
    m26_cmd bench run -i "$LAB/inventories/m26.yml" --dataset "$DATASET" $cp_preload $cp_flags \
        --basic --label "$cp_label" --out "$cp_out" ${OVERWRITE:+--overwrite} || die "the capture $cp_label failed"
}

# every node restarted, so every row starts from its archives, and waited for: every member up with the control
# group's three voters, then a settle for its leaders to move
restart_settled() {
    echo "== $(date -u +%FT%TZ) restarting the cluster"
    m26_cmd restart -i "$LAB/inventories/m26.yml" || die "the cluster did not restart"
    rs_tries=0
    until m26_cmd status -i "$LAB/inventories/m26.yml" 2>/dev/null | grep -Eq 'voters 3 +learners [0-9]+ +up 3 '; do
        rs_tries=$((rs_tries + 1)); [ $rs_tries -lt 300 ] || die "the cluster was not up five minutes after its restart"
        sleep 1
    done
    sleep $SETTLE
}

# the side cluster taken down, whichever way a round ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    m26_cmd destroy -i "$LAB/inventories/m26.yml" --yes
    CURRENT=
}

# the cluster bootstrapped fresh from its inventory
bootstrap() {
    inventory "$LAB/inventories/m26.yml"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster"
    CURRENT=m26
    m26_cmd bootstrap -i "$LAB/inventories/m26.yml" || die "the cluster did not bootstrap"
}

# one round: the load, a restart, the cell beside a listing of each bucket, each listed alone
round() {
    rd=m26-r$1
    bootstrap
    capture "$rd-load" "$LOAD" "$LOAD_PRELOAD"
    restart_settled
    capture "$rd-inline" "$COMMON $TIMES --events none,scan --event-table Inline" "$LATER"
    capture "$rd-striped" "$COMMON $TIMES --events scan --event-table Striped" "$LATER"
    capture "$rd-alone" "$ALONE --duration $LIST_SECS --warmup 0" "$LATER"
    teardown
}

cmd_run() {
    [ -s "$DATASET/Inline.yaml" ] || die "no dataset at $DATASET: \`data\` writes it"
    build_ok
    [ -n "${QUICK:-}" ] && ROUNDS=1
    mkdir -p "$LAB/captures" "$LAB/inventories"
    no_bench_cluster
    hold
    CURRENT=
    trap 'teardown; pools_clean; restore' EXIT
    trap 'exit 143' INT TERM
    pools_setup
    rn_round=$ROUND_FROM
    while [ "$rn_round" -le "$ROUNDS" ]; do
        round "$rn_round"
        rn_round=$((rn_round + 1))
    done
    echo "== $(date -u +%FT%TZ) done"
}

cmd_start() {
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/m26-exit-lab.sh"
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306), with a user unit's open
    # files raised past its soft 1024
    sudo systemd-run --unit=m26-exit --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=BUILD="$BUILD" --setenv=ROUNDS="$ROUNDS" \
        --setenv=ROUND_FROM="$ROUND_FROM" --setenv=DATASET="$DATASET" --setenv=CELL_DATASET="$CELL_DATASET" \
        --setenv=NODE_MEMORY="$NODE_MEMORY" --setenv=QUICK="${QUICK:-}" --setenv=OVERWRITE="${OVERWRITE:-}" \
        --setenv=LIST_SECS="$LIST_SECS" --setenv=EVENT_TIMEOUT="$EVENT_TIMEOUT" \
        sh -c "exec sh $LAB/run/m26-exit-lab.sh run >> $LAB/run/m26.log 2>&1"
    echo "started m26-exit; tail -f $LAB/run/m26.log"
}

cmd_stop() {
    st_main=$(systemctl show m26-exit -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "m26-exit is not running"
    # the script, then the bench under it, so its trap puts the hosts back once the bench exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_bench in $st_child $(pgrep -P "$st_child"); do
            kill -INT "$st_bench" 2>/dev/null
        done
    done
    st_tries=0
    while [ "$(systemctl show m26-exit -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "m26-exit is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/m26.log"
}

cmd_status() {
    systemctl show m26-exit -p ActiveState --value
    grep '^== ' "$LAB/run/m26.log" 2>/dev/null | tail -n 5
}

# every capture slimmed into the results by the exit's build, the cell's series kept beside a listing
cmd_fetch() {
    mkdir -p "$OUT/captures"
    # absolute, since the admin program runs from the worktree's project
    fe_out=$(cd "$OUT/captures" && pwd)
    for dir in "$LAB"/captures/m26-*/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        case $name in
            *-inline | *-striped)
                m26_cmd bench slim "$dir" --keep-series rw50/b1/scan -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
            *) m26_cmd bench slim "$dir" -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
        esac
    done
    ls "$fe_out" | wc -l
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    verify) cmd_verify ;;
    build) cmd_build ;;
    data) cmd_data ;;
    check) cmd_check ;;
    run) cmd_run ;;
    start) cmd_start ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    *) die "snapshot | build | data | check | run | start | status | stop | fetch | verify" ;;
esac
