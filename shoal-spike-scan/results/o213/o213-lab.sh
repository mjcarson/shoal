#!/bin/sh
# O213's A/B on the lab: M26's exit's harness, Inline listed alone, side A (the commit before O213's change) against
# side B (O213's change: a cluster scan's client deals its tablets to lanes in runs of a slot's tablets), on the side
# cluster `m26` of the lab's three hosts
# (docs/src/appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records).
# Taken from o191-lab.sh, O191's own. Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/o213/o213-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-scan/results/o213/o213-lab.sh build      # both sides' programs, znver1, one codegen unit, one after the other
#   sh shoal-spike-scan/results/o213/o213-lab.sh data       # the dataset folder: the cell linked, Inline described
#   sh shoal-spike-scan/results/o213/o213-lab.sh check      # both worktrees clean and built, the dataset there
#   QUICK=1 LAB=<another> sh shoal-spike-scan/results/o213/o213-lab.sh start   # one round, short arms, a tenth of the bucket
#   sh shoal-spike-scan/results/o213/o213-lab.sh start           # ROUNDS rounds, in a unit refusing a manual stop
#   sh shoal-spike-scan/results/o213/o213-lab.sh status | stop | fetch | verify
#
# Each side is a worktree at its commit ($WT/wt-a at SIDE_A, $WT/wt-b at SIDE_B), its glommio, openraft and
# base2histogram links beside it, shoal-spike-scan's programs built for the Zen1 hosts into its own target/deploy as
# one codegen unit, as m23-lab.sh builds them, so M23's Big rounds run the same programs (AB_A and AB_B at these
# worktrees). The worktrees live apart from LAB, so a quick pass under its own LAB runs the same builds. The side
# cluster is M26's: M23's hosts and cores at NODE_MEMORY a node, every scan setting the product's default, Inline
# bound to a pool of three copies holding objects up to 16 KiB inline, Striped described by no object, a pool device
# a host made under the SSD's mount for the run and removed after it.
#
# O213 changes the client, not the node: **every capture is driven by its own side's admin program**, whose client
# deals the listing's tablets, where O191's harness drove both sides with side B's. Both sides' nodes are the same
# code; each arm still runs its side's node program.
#
# A round, on a cluster bootstrapped fresh:
#   - load: every described object of Inline put, 64 in flight, and a short listing of it, by the round's first side;
#   - every node restarted and settled, so every row starts from its archives;
#   - two arms, ABBA by round: the cluster upgraded onto the arm's side's node program, every node restarted
#     whether or not its program changed (`upgrade --force`), settled, then Inline listed whole back to back for
#     LIST_SECS by that side's admin program, nothing beside it.
# Both sides list one load in turn, each after a restart of every node. The tmdb node, the maintenance timers and
# the governors are held for a run and put back on every way out; every change is recorded in
# o213-host-changes.txt, which `verify` checks against the snapshot. Never edit this file while its unit runs:
# `start` runs a copy of it.

set -u

REPO=$(pwd)
LAB=${LAB:-$REPO/target/lab/o213}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o213/lab}
SIDE_A=${SIDE_A:-05ae8ed3}
SIDE_B=${SIDE_B:-2ca8b347}
# the two sides' worktrees, apart from LAB so a quick pass and M23's Big rounds run the same builds
WT=${WT:-$REPO/target/lab/o213}
# every path absolute, since an admin command runs from its worktree's project (m23-lab-needs-absolute-paths)
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
case $WT in /*) ;; *) WT=$REPO/$WT ;; esac
SNAP=$LAB/snap
CHANGES=$OUT/o213-host-changes.txt
HOSTS="europa titan hyperion"
# the cell, M23's own, linked into the folder beside the bucket's description; no arm reads it
CELL_DATASET=${CELL_DATASET:-$REPO/target/lab/m23/dataset}
DATASET=${DATASET:-$LAB/dataset}
case $DATASET in /*) ;; *) DATASET=$REPO/$DATASET ;; esac
NODE_MEMORY=${NODE_MEMORY:-6Gi}
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
INLINE_OBJECTS=${INLINE_OBJECTS:-262144}
INLINE_SIZE=${INLINE_SIZE:-16KiB}
DRIVER_CPUS=12-15,28-31
LIST_SECS=${LIST_SECS:-120}
SETTLE=30
# the load: every described object of Inline, or a tenth for a quick pass, and a short listing of it
INLINE_SHARE=100%
LOAD="--list-buckets Inline --concurrency 64 --duration 5 --warmup 1 --runs 1"
# every arm after it attached to the bucket it lists, putting nothing
LATER="--attach --yes-write --preload 0% --preload-file Cell=0% --preload-file Inline=0%"
ALONE="--preloaded --list-buckets Inline --runs 1"
if [ -n "${QUICK:-}" ]; then
    INLINE_SHARE=10%
    LIST_SECS=20
fi
LOAD_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=0% --preload-file Inline=$INLINE_SHARE"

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
    echo "o213-lab: $*" >&2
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
        changed "$ps_host: $ps_pool made for O213's A/B, owned by shoal"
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
# the two sides' builds, the cluster and its runs

# a side's worktree, by its letter
wt_of() {
    case $1 in A) echo "$WT/wt-a" ;; B) echo "$WT/wt-b" ;; *) die "no side $1" ;; esac
}

# a side's node program
server_of() {
    echo "$(wt_of "$1")/target/deploy/release/m26-node"
}

build_ok() {
    for bo_side in A B; do
        bo_wt=$(wt_of $bo_side)
        [ -x "$bo_wt/target/deploy/release/m26-node" ] && [ -x "$bo_wt/target/deploy/release/m26" ] \
            || die "build side $bo_side's programs in $bo_wt first (\`build\`)"
        [ -z "$(git -C "$bo_wt" status --porcelain --untracked-files=no)" ] || die "$bo_wt has uncommitted changes"
    done
}

# both sides' programs built for the Zen1 hosts, each in its worktree from its own target dir as one codegen unit
# (ab-builds-one-codegen-unit), the whole of shoal-spike-scan as m23-lab.sh builds it, one after the other, never at
# once: glommio's build script configures liburing in the shared checkout
cmd_build() {
    mkdir -p "$WT"
    for bd_link in glommio openraft base2histogram; do
        [ -e "$WT/$bd_link" ] || ln -s "$(dirname "$REPO")/$bd_link" "$WT/$bd_link"
    done
    for bd_side in A B; do
        bd_wt=$(wt_of $bd_side)
        case $bd_side in A) bd_commit=$SIDE_A ;; B) bd_commit=$SIDE_B ;; esac
        [ -d "$bd_wt" ] || git worktree add --detach "$bd_wt" "$bd_commit" || die "no worktree for side $bd_side"
        [ "$(git -C "$bd_wt" rev-parse HEAD)" = "$(git rev-parse "$bd_commit")" ] || die "$bd_wt is not at $bd_commit"
        (cd "$bd_wt" && CARGO_TARGET_DIR="$bd_wt/target/deploy" RUSTFLAGS="-C target-cpu=znver1" \
            CARGO_PROFILE_RELEASE_CODEGEN_UNITS="${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-1}" \
            cargo build -q --release -p shoal-spike-scan) || die "side $bd_side's build failed"
        sha256sum "$bd_wt/target/deploy/release/m26-node" "$bd_wt/target/deploy/release/m26" \
            "$bd_wt/target/deploy/release/x16-node" "$bd_wt/target/deploy/release/x16"
    done
}

# the dataset folder: the cell linked, never copied, and the bucket described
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
    printf '`Cell.jsonl` is `%s/Cell.jsonl`, linked by o213-lab.sh; `Inline.yaml` describes %s objects of %s, as M26 exit'"'"'s.\n' \
        "$CELL_DATASET" "$INLINE_OBJECTS" "$INLINE_SIZE" > "$DATASET/README.md"
    cat "$DATASET/README.md"
}

cmd_check() {
    build_ok
    for ck_side in A B; do
        echo "side $ck_side: $(git -C "$(wt_of $ck_side)" log --oneline -1); node $(sha256sum "$(server_of $ck_side)" | cut -c1-16)"
    done
    for ck_file in Cell.jsonl Inline.yaml; do
        [ -s "$DATASET/$ck_file" ] || die "no $ck_file in $DATASET: \`data\` writes it"
    done
    echo "dataset: $DATASET"
    no_bench_cluster
    roots_ok
}

# the side cluster's inventory, its nodes running a side's program: M23's hosts and cores, a pool device a host
inventory() {
    in_path=$1; in_server=$2
    mkdir -p "$(dirname "$in_path")"
    cat > "$in_path" <<YAML
# M26's exit's side cluster on the lab, written by o213-lab.sh for O213's A/B: ListLab on M23's hosts and cores, a
# node's memory $NODE_MEMORY, every scan setting the product's default; Inline held inline
name: m26
server: $in_server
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

# one of a side's admin commands, from its worktree's project, its deployments under $LAB alone
m26_side() {
    ms_wt=$(wt_of "$1"); shift
    # shellcheck disable=SC2068
    (cd "$ms_wt/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c $DRIVER_CPUS "$ms_wt/target/deploy/release/m26" "$@")
}

# one of side B's admin commands, for what drives no scan: status, restarts, upgrades, slims
m26_cmd() {
    m26_side B "$@"
}

# one run of the cluster, driven by a side's admin program from its worktree, whose client deals the listing's
# tablets; the bench refuses to measure a dirty worktree
capture() {
    cp_label=$1; cp_flags=$2; cp_preload=$3; cp_side=$4
    cp_out=$LAB/captures/$cp_label
    [ -z "${OVERWRITE:-}" ] && [ -e "$cp_out" ] && die "$cp_out is there already: another LAB, or OVERWRITE=1 to take it again"
    roots_ok
    echo "== $(date -u +%FT%TZ) $cp_label (node $(sha256sum "$(sed -n 's/^server: //p' "$LAB/inventories/m26.yml")" | cut -c1-16), driver $cp_side $(sha256sum "$(wt_of "$cp_side")/target/deploy/release/m26" | cut -c1-16))"
    # shellcheck disable=SC2086
    m26_side "$cp_side" bench run -i "$LAB/inventories/m26.yml" --dataset "$DATASET" $cp_preload $cp_flags \
        --basic --label "$cp_label" --out "$cp_out" ${OVERWRITE:+--overwrite} || die "the capture $cp_label failed"
}

# wait until every member is up with the control group's three voters, then a settle for its leaders to move
settled() {
    rs_tries=0
    until m26_cmd status -i "$LAB/inventories/m26.yml" 2>/dev/null | grep -Eq 'voters 3 +learners [0-9]+ +up 3 '; do
        rs_tries=$((rs_tries + 1)); [ $rs_tries -lt 300 ] || die "the cluster was not up five minutes after its restart"
        sleep 1
    done
    sleep $SETTLE
}

# every node restarted, so every row starts from its archives, and waited for
restart_settled() {
    echo "== $(date -u +%FT%TZ) restarting the cluster"
    m26_cmd restart -i "$LAB/inventories/m26.yml" || die "the cluster did not restart"
    settled
}

# the cluster put onto a side's node program, every node restarted whether or not its program changed
onto_side() {
    os_side=$1
    inventory "$LAB/inventories/m26.yml" "$(server_of "$os_side")"
    echo "== $(date -u +%FT%TZ) upgrading the cluster onto side $os_side"
    m26_cmd upgrade -i "$LAB/inventories/m26.yml" --force || die "the cluster did not take side $os_side"
    settled
}

# the side cluster taken down, whichever way a round ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    m26_cmd destroy -i "$LAB/inventories/m26.yml" --yes
    CURRENT=
}

# the cluster bootstrapped fresh from its inventory, on a side's program
bootstrap() {
    inventory "$LAB/inventories/m26.yml" "$(server_of "$1")"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster"
    CURRENT=m26
    m26_cmd bootstrap -i "$LAB/inventories/m26.yml" || die "the cluster did not bootstrap"
}

# one round: the load, a restart, then each side's arm in the round's order
round() {
    rd=o213-r$1
    # ABBA by round
    if [ $(($1 % 2)) -eq 1 ]; then rd_sides="A B"; else rd_sides="B A"; fi
    bootstrap "${rd_sides%% *}"
    capture "$rd-load" "$LOAD" "$LOAD_PRELOAD" "${rd_sides%% *}"
    restart_settled
    for rd_side in $rd_sides; do
        onto_side "$rd_side"
        capture "$rd-$rd_side" "$ALONE --duration $LIST_SECS --warmup 0" "$LATER" "$rd_side"
    done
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
    cp "$0" "$LAB/run/o213-lab.sh"
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306), with a user unit's open
    # files raised past its soft 1024
    sudo systemd-run --unit=o213-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=SIDE_A="$SIDE_A" --setenv=SIDE_B="$SIDE_B" --setenv=WT="$WT" \
        --setenv=ROUNDS="$ROUNDS" --setenv=ROUND_FROM="$ROUND_FROM" --setenv=DATASET="$DATASET" \
        --setenv=CELL_DATASET="$CELL_DATASET" --setenv=NODE_MEMORY="$NODE_MEMORY" --setenv=QUICK="${QUICK:-}" \
        --setenv=OVERWRITE="${OVERWRITE:-}" --setenv=LIST_SECS="$LIST_SECS" \
        sh -c "exec sh $LAB/run/o213-lab.sh run >> $LAB/run/o213.log 2>&1"
    echo "started o213-lab; tail -f $LAB/run/o213.log"
}

cmd_stop() {
    st_main=$(systemctl show o213-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "o213-lab is not running"
    # the script, then the bench under it, so its trap puts the hosts back once the bench exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_bench in $st_child $(pgrep -P "$st_child"); do
            kill -INT "$st_bench" 2>/dev/null
        done
    done
    st_tries=0
    while [ "$(systemctl show o213-lab -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "o213-lab is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/o213.log"
}

cmd_status() {
    systemctl show o213-lab -p ActiveState --value
    grep '^== ' "$LAB/run/o213.log" 2>/dev/null | tail -n 5
}

# every capture slimmed into the results by side B's build, each arm's nodes' series kept, which the report reads
# each member's scan figures from
cmd_fetch() {
    mkdir -p "$OUT/captures"
    # absolute, since the admin program runs from the worktree's project
    fe_out=$(cd "$OUT/captures" && pwd)
    for dir in "$LAB"/captures/o213-*/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        case $name in
            *-load) m26_cmd bench slim "$dir" -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
            *) m26_cmd bench slim "$dir" --keep-series list/Inline/none -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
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
