#!/bin/sh
# o190-beside-the-cell on the lab: the reference cell beside a listing of Inline whose every object was got after the
# restart, side A sharing each such row whole as before O190 and side B capturing it as its fields (O190), on M26's
# side cluster `m26` of the lab's three hosts (docs/src/appendix/todos.md#a-listing-of-recently-read-rows-beside-the-cell).
# Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/o190-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-scan/results/o190-lab.sh build      # the node and admin program, znver1, one codegen unit
#   sh shoal-spike-scan/results/o190-lab.sh data       # the dataset folder: the cell linked, Inline described
#   sh shoal-spike-scan/results/o190-lab.sh check      # the worktree clean and built, the dataset there
#   QUICK=1 sh shoal-spike-scan/results/o190-lab.sh start   # one round, A then B, short arms, one listing each
#   EVENT_REPEAT=<n> sh shoal-spike-scan/results/o190-lab.sh start   # ROUNDS rounds, in a unit refusing a manual stop
#   sh shoal-spike-scan/results/o190-lab.sh status | stop | fetch | verify
#
# One build is both sides: a worktree at the harness's commit ($LAB/wt, BUILD), its glommio, openraft and
# base2histogram links beside it, `m26-node` and `m26` (shoal-spike-scan's ListLab) built for the Zen1 hosts as one
# codegen unit into its own target/deploy. Side A is that node with `M26_RESIDENT_WHOLE=1` in a drop-in of its unit on
# every host, which arms `faults::capture_resident_whole` at its start; side B is it without. The side cluster is
# M26's, M23's hosts and cores, at NODE_MEMORY a node: every copy of Inline's 262,144 rows of 16 KiB resident counts
# about 4 GiB a node, past what M26's 6 GiB gave its rows. Inline is bound to a pool of three copies holding objects
# up to 16 KiB inline; Striped stays bound and describes nothing.
#
# A round, on a cluster bootstrapped fresh:
#   - load: the cell's first 100,000 rows and every described object of Inline put, 64 in flight, a few seconds of
#     reads and a short listing;
#   - two arms, ABBA by round: the side's environment written, every node restarted and settled, so every row starts
#     from its archives; then a capture whose get pass (F171) gets every Inline object once through each member at
#     `One`, so every copy is resident as read since the restart, and the cell (rw50, warmed 100 s past the 970 EVOs'
#     change of flush, item 351) beside a listing of Inline asked at 30%, repeated EVENT_REPEAT times back to back
#     inside one window (F171).
# The tmdb node, the maintenance timers and the governors are held for a run and put back on every way out, as is the
# drop-in; every change is recorded in o190-host-changes.txt, which `verify` checks against the snapshot. Never edit
# this file while its unit runs: `start` runs a copy of it.

set -u

REPO=$(pwd)
LAB=${LAB:-$REPO/target/lab/o190}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o190/lab}
BUILD=${BUILD:-$LAB/wt}
SNAP=$LAB/snap
CHANGES=$OUT/o190-host-changes.txt
HOSTS="europa titan hyperion"
# the rounds' cell, M23's own, linked into the folder beside the bucket's description
CELL_DATASET=${CELL_DATASET:-$REPO/target/lab/m23/dataset}
DATASET=${DATASET:-$LAB/dataset}
NODE_MEMORY=${NODE_MEMORY:-10Gi}
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
INLINE_OBJECTS=${INLINE_OBJECTS:-262144}
INLINE_SIZE=${INLINE_SIZE:-16KiB}
# how many whole listings back to back make the event's one window, set from the quick pass
EVENT_REPEAT=${EVENT_REPEAT:-1}
EVENT_TIMEOUT=${EVENT_TIMEOUT:-1200}
DRIVER_CPUS=12-15,28-31
SETTLE=30
# the side cluster's unit on every host, and the drop-in side A's environment is written to
UNIT=shoal-m26.service
DROPIN=/etc/systemd/system/$UNIT.d
DROPIN_FILE=$DROPIN/o190-env.conf
# the load: the cell's first rows and every described object, a few seconds of reads and a short listing of Inline
LOAD_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Inline=100%"
LOAD="--workloads read100 --bundles 1 --tables Cell:1 --list-buckets Inline --concurrency 64 --duration 5 --warmup 1 \
--runs 1"
# every arm after it attached to its rows, putting no object but the one a listing's preload puts again
LATER="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Inline=0%"
TIMES="--duration 60 --warmup 100"
PREFIX=o190
if [ -n "${QUICK:-}" ]; then
    TIMES="--duration 15 --warmup 5"
    EVENT_REPEAT=1
    PREFIX=o190q
fi
ARM="--preloaded --yes-events --get-buckets Inline --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--events scan --event-table Inline --event-at 30 --event-repeat $EVENT_REPEAT --event-timeout $EVENT_TIMEOUT --runs 1"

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
    echo "o190-lab: $*" >&2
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
    on "$sn_host" "ls -d /xfs/shoal-m26* /optane/shoal-m26* /opt/shoal-deploy/m26* $DROPIN 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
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
        changed "$ps_host: $ps_pool made for o190-beside-the-cell, owned by shoal"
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
# the build, the sides, the cluster and its runs

build_ok() {
    [ -x "$BUILD/target/deploy/release/m26-node" ] && [ -x "$BUILD/target/deploy/release/m26" ] \
        || die "build the programs in $BUILD first (\`build\`)"
    [ -z "$(git -C "$BUILD" status --porcelain --untracked-files=no)" ] || die "$BUILD has uncommitted changes"
}

# the node and admin program built for the Zen1 hosts in the worktree, as one codegen unit, from its own target dir
cmd_build() {
    mkdir -p "$LAB"
    for bd_link in glommio openraft base2histogram; do
        [ -e "$LAB/$bd_link" ] || ln -s "$(dirname "$REPO")/$bd_link" "$LAB/$bd_link"
    done
    [ -d "$BUILD" ] || git worktree add --detach "$BUILD" HEAD || die "no worktree at $BUILD"
    (cd "$BUILD" && CARGO_TARGET_DIR="$BUILD/target/deploy" RUSTFLAGS="-C target-cpu=znver1" \
        CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
        cargo build -q --release -p shoal-spike-scan --bin m26-node --bin m26) || die "the build failed"
    git -C "$BUILD" log --oneline -1
    sha256sum "$BUILD/target/deploy/release/m26-node" "$BUILD/target/deploy/release/m26"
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
    printf '`Cell.jsonl` is `%s/Cell.jsonl`, linked by o190-lab.sh; `Inline.yaml` describes %s objects of %s, as M26 exit'"'"'s.\n' \
        "$CELL_DATASET" "$INLINE_OBJECTS" "$INLINE_SIZE" > "$DATASET/README.md"
    cat "$DATASET/README.md"
}

cmd_check() {
    build_ok
    echo "build: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/m26-node" | cut -c1-16)"
    for ck_file in Cell.jsonl Inline.yaml; do
        [ -s "$DATASET/$ck_file" ] || die "no $ck_file in $DATASET: \`data\` writes it"
    done
    echo "dataset: $DATASET"
    no_bench_cluster
    roots_ok
}

# the side cluster's inventory: M23's hosts and cores at NODE_MEMORY, a pool device a host
inventory() {
    in_path=$1
    mkdir -p "$(dirname "$in_path")"
    cat > "$in_path" <<YAML
# M26's exit's side cluster on the lab, written by o190-lab.sh for o190-beside-the-cell: ListLab on M23's hosts and
# cores, a node's memory $NODE_MEMORY, every scan setting the product's default; Inline held inline, every copy got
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

# one of the admin commands, from the worktree's project, its deployments under $LAB alone
m26_cmd() {
    # shellcheck disable=SC2068
    (cd "$BUILD/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c $DRIVER_CPUS "$BUILD/target/deploy/release/m26" "$@")
}

# one run of the cluster, driven by the admin program from the worktree, which the bench refuses to measure if it is
# dirty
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

# a side's environment on every host, read by each node at its next start: side A's drop-in arms
# `faults::capture_resident_whole` through m26-node, side B's is no drop-in at all
side_env() {
    se_side=$1
    for se_host in $HOSTS; do
        on "$se_host" "systemctl cat $UNIT > /dev/null" || die "$se_host runs no $UNIT"
        case $se_side in
            A) printf '[Service]\nEnvironment=M26_RESIDENT_WHOLE=1\n' \
                   | on_stdin "$se_host" "sudo mkdir -p $DROPIN && sudo tee $DROPIN_FILE > /dev/null && sudo systemctl daemon-reload" \
                   || die "$se_host's drop-in could not be written" ;;
            B) on "$se_host" "sudo rm -f $DROPIN_FILE; sudo rmdir $DROPIN 2>/dev/null; sudo systemctl daemon-reload" \
                   || die "$se_host's drop-in could not be removed" ;;
            *) die "no side $se_side" ;;
        esac
    done
    ENV_SET=1
    changed "every host: side $se_side's environment ($DROPIN_FILE $( [ "$se_side" = A ] && echo written || echo removed ))"
}

# the drop-in gone from every host, whichever way a run ends
side_env_gone() {
    [ -n "${ENV_SET:-}" ] || return 0
    for sg_host in $HOSTS; do
        on "$sg_host" "sudo rm -f $DROPIN_FILE; sudo rmdir $DROPIN 2>/dev/null; sudo systemctl daemon-reload"
    done
    ENV_SET=
    changed "every host: $DROPIN_FILE removed"
}

# run a script on a host with this shell's stdin fed through to it, so a file can be piped to a remote command
on_stdin() {
    os_host=$1; shift
    if [ "$os_host" = europa ]; then sh -c "$*"; else ssh -o BatchMode=yes "$os_host" "$*"; fi
}

# what each host's running node was started with, so each capture names its side
env_read() {
    er_file=$1
    mkdir -p "$(dirname "$er_file")"
    for er_host in $HOSTS; do
        echo "$er_host $(on "$er_host" 'pid=$(pgrep -f "[m]26-node serve" | head -1); sudo cat /proc/$pid/environ | tr "\0" "\n" | grep -E "^M26_|^MIMALLOC_" | tr "\n" " "')"
    done > "$er_file"
    cat "$er_file"
}

# the side cluster taken down, whichever way a round ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    m26_cmd destroy -i "$LAB/inventories/m26.yml" --yes
    CURRENT=
}

# the cluster bootstrapped fresh from its inventory, side B's environment on every host
bootstrap() {
    inventory "$LAB/inventories/m26.yml"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster"
    CURRENT=m26
    m26_cmd bootstrap -i "$LAB/inventories/m26.yml" || die "the cluster did not bootstrap"
}

# one round: the load, then each side's arm in the round's order, each after a restart onto its environment
round() {
    rd=$PREFIX-r$1
    # ABBA by round
    if [ $(($1 % 2)) -eq 1 ]; then rd_sides="A B"; else rd_sides="B A"; fi
    bootstrap
    capture "$rd-load" "$LOAD" "$LOAD_PRELOAD"
    for rd_side in $rd_sides; do
        side_env "$rd_side"
        restart_settled
        env_read "$LAB/env/$rd-$rd_side.txt"
        capture "$rd-$rd_side" "$ARM $TIMES" "$LATER"
    done
    side_env B
    teardown
}

cmd_run() {
    [ -s "$DATASET/Inline.yaml" ] || die "no dataset at $DATASET: \`data\` writes it"
    build_ok
    [ -n "${QUICK:-}" ] && ROUNDS=1
    mkdir -p "$LAB/captures" "$LAB/inventories" "$LAB/env"
    no_bench_cluster
    hold
    CURRENT=
    trap 'teardown; side_env_gone; pools_clean; restore' EXIT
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
    cp "$0" "$LAB/run/o190-lab.sh"
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306), with a user unit's open
    # files raised past its soft 1024
    sudo systemd-run --unit=o190-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=BUILD="$BUILD" \
        --setenv=ROUNDS="$ROUNDS" --setenv=ROUND_FROM="$ROUND_FROM" --setenv=DATASET="$DATASET" \
        --setenv=CELL_DATASET="$CELL_DATASET" --setenv=NODE_MEMORY="$NODE_MEMORY" --setenv=QUICK="${QUICK:-}" \
        --setenv=OVERWRITE="${OVERWRITE:-}" --setenv=EVENT_REPEAT="$EVENT_REPEAT" --setenv=EVENT_TIMEOUT="$EVENT_TIMEOUT" \
        sh -c "exec sh $LAB/run/o190-lab.sh run >> $LAB/run/o190.log 2>&1"
    echo "started o190-lab; tail -f $LAB/run/o190.log"
}

cmd_stop() {
    st_main=$(systemctl show o190-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "o190-lab is not running"
    # the script, then the bench under it, so its trap puts the hosts back once the bench exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_bench in $st_child $(pgrep -P "$st_child"); do
            kill -INT "$st_bench" 2>/dev/null
        done
    done
    st_tries=0
    while [ "$(systemctl show o190-lab -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "o190-lab is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/o190.log"
}

cmd_status() {
    systemctl show o190-lab -p ActiveState --value
    grep '^== ' "$LAB/run/o190.log" 2>/dev/null | tail -n 5
}

# every capture slimmed into the results, the cell's series kept beside the listing, and each arm's environment
cmd_fetch() {
    mkdir -p "$OUT/captures" "$OUT/env"
    # absolute, since the admin program runs from the worktree's project
    fe_out=$(cd "$OUT/captures" && pwd)
    for dir in "$LAB"/captures/o190*-r*/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        case $name in
            *-load) m26_cmd bench slim "$dir" -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
            *) m26_cmd bench slim "$dir" --keep-series rw50/b1/scan -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
        esac
    done
    cp "$LAB"/env/*.txt "$OUT/env/" 2>/dev/null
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
