#!/bin/sh
# M27's exit on the lab, its side cluster's half: the reference cell beside ordered reads of a declared table, of its
# entries and of its whole rows, and the ordered kind alone, on a side cluster `m27` of the lab's three hosts
# (docs/src/future-work/scans/m27-exit.md). X21's legs in process are x21-lab.sh's, on the exit's lab branch. Run from
# the repository root on europa:
#
#   sh shoal-spike-scan/results/m27-exit-lab.sh snapshot   # every host's state, before anything
#   sh shoal-spike-scan/results/m27-exit-lab.sh build      # the exit's node and admin program, znver1, in its worktree
#   sh shoal-spike-scan/results/m27-exit-lab.sh data       # the dataset folder: the rounds' cell linked, Series written
#   sh shoal-spike-scan/results/m27-exit-lab.sh check      # the worktree clean and built, the dataset there
#   QUICK=1 sh shoal-spike-scan/results/m27-exit-lab.sh start   # one round, short arms
#   sh shoal-spike-scan/results/m27-exit-lab.sh start           # ROUNDS rounds, in a unit refusing a manual stop
#   sh shoal-spike-scan/results/m27-exit-lab.sh status | stop | fetch | verify
#
# The build is a worktree at the commit (BUILD, $LAB/wt unless set), its glommio, openraft and base2histogram links
# beside it, its programs `m27-node` and `m27` (shoal-spike-scan's SeriesLab: the scans spikes' cell beside `Series`,
# a declared order of streams' sequences spread over four tablets a stream) built for the Zen1 hosts into its own
# target/deploy. The side cluster is M23's hosts and cores at NODE_MEMORY a node, every scan setting the product's
# default.
#
# A round, each on a cluster bootstrapped fresh:
#   - load: the cell's first 100,000 rows and every row of Series written, a few seconds of reads and one short arm of
#     ordered scans;
#   - every node restarted and settled, so every row starts from its archives;
#   - entries: the cell (rw50, warmed 100 s past the 970 EVOs' change of flush, item 351) alone and beside an ordered
#     read of every stream of Series in turn, its entries, asked at 30 s and cut at its marks;
#   - rows: the same beside an ordered read of every stream's whole rows;
#   - alone: ordered scans of one stream after another, entries and whole rows, for ORDER_SECS each, nothing beside;
#   - fresh: every node restarted and settled, and the same again, so each device's cost a byte is learned again from
#     its own scans and not from the rows' walks before it (found by the exit's quick pass, 2026-11-22).
# The tmdb node, the maintenance timers and the governors are held for a run and put back on every way out; every
# change is recorded in m27-exit-host-changes.txt, which `verify` checks against the snapshot. Never edit this file
# while its unit runs: `start` runs a copy of it.

set -u

REPO=$(pwd)
LAB=${LAB:-$REPO/target/lab/m27-exit/side}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/m27-exit}
BUILD=${BUILD:-$LAB/wt}
SNAP=$LAB/snap
CHANGES=$OUT/m27-exit-host-changes.txt
HOSTS="europa titan hyperion"
# the rounds' cell, M23's own, linked into the exit's folder beside Series
CELL_DATASET=${CELL_DATASET:-$REPO/target/lab/m23/dataset}
DATASET=${DATASET:-$LAB/dataset}
NODE_MEMORY=${NODE_MEMORY:-6Gi}
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
# Series: its streams, each one placement value, and each stream's sequences, each one partition
STREAMS=${STREAMS:-64}
SEQS=${SEQS:-65536}
DRIVER_CPUS=12-15,28-31
EVENT_TIMEOUT=${EVENT_TIMEOUT:-1200}
ORDER_SECS=${ORDER_SECS:-120}
SETTLE=30
# every capture after the load attached to its rows, which it reads the keys and Series' placement values of, and
# writes no row of either: the load wrote them (--preloaded)
LATER="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Series=100%"
# the load: the cell's first rows, every row of Series, a few seconds of reads and a short arm of ordered scans
LOAD_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Series=100%"
LOAD="--workloads read100 --bundles 1 --tables Cell:1 --order-tables Series --concurrency 64 --duration 5 \
--warmup 1 --runs 1"
COMMON="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--event-at 30 --event-timeout $EVENT_TIMEOUT --runs 1"
TIMES="--duration 60 --warmup 100"
ALONE="--preloaded --order-tables Series --order-rows --runs 1"
if [ -n "${QUICK:-}" ]; then
    TIMES="--duration 15 --warmup 5"
    ORDER_SECS=20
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
    echo "m27-exit-lab: $*" >&2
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
    on "$sn_host" "ls -d /xfs/shoal-m27* /optane/shoal-m27* /opt/shoal-deploy/m27* 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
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

# ---------------------------------------------------------------------------------------------
# the exit's build, its cluster and its runs

build_ok() {
    [ -x "$BUILD/target/deploy/release/m27-node" ] && [ -x "$BUILD/target/deploy/release/m27" ] \
        || die "build the exit's programs in $BUILD first (\`build\`)"
    [ -z "$(git -C "$BUILD" status --porcelain --untracked-files=no)" ] || die "$BUILD has uncommitted changes"
}

# the exit's programs built for the Zen1 hosts in its worktree, from its own target dir
cmd_build() {
    [ -d "$BUILD" ] || die "no worktree at $BUILD: \`git worktree add --detach $BUILD <commit>\` beside a glommio link at $(dirname "$BUILD")/glommio"
    [ -e "$(dirname "$BUILD")/glommio" ] || die "no glommio at $(dirname "$BUILD")/glommio: link it to the repository's sibling checkout"
    (cd "$BUILD" && CARGO_TARGET_DIR="$BUILD/target/deploy" RUSTFLAGS="-C target-cpu=znver1" \
        cargo build -q --release -p shoal-spike-scan --bin m27-node --bin m27) || die "the build failed"
    sha256sum "$BUILD/target/deploy/release/m27-node" "$BUILD/target/deploy/release/m27"
}

# the dataset folder: the rounds' cell linked, never copied, and Series written from its streams and sequences, a
# stream's sequences in order, every value and body made from the pair so no two rows compress alike
cmd_data() {
    [ -s "$CELL_DATASET/Cell.jsonl" ] || die "no cell at $CELL_DATASET: m23-lab.sh's \`data\` writes it"
    mkdir -p "$DATASET"
    ln -f "$CELL_DATASET/Cell.jsonl" "$DATASET/Cell.jsonl" || die "Cell.jsonl could not be linked: put DATASET on its filesystem"
    python3 -I - "$DATASET/Series.csv" "$STREAMS" "$SEQS" <<'PY' || die "Series.csv could not be written"
import sys
path, streams, seqs = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
with open(path, "w", encoding="ascii") as out:
    out.write("stream,seq,value,body\n")
    for stream in range(streams):
        for seq in range(seqs):
            mixed = (stream * 0x9E3779B97F4A7C15 + seq * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
            out.write(f"{stream},{seq},{mixed % 1000003 - 500000},{mixed:016x}{mixed ^ 0xA5A5A5A5A5A5A5A5:016x}{seq:016x}\n")
PY
    printf '`Cell.jsonl` is `%s/Cell.jsonl`, linked by m27-exit-lab.sh; `Series.csv` is %s streams of %s sequences, written by it.\n' \
        "$CELL_DATASET" "$STREAMS" "$SEQS" > "$DATASET/README.md"
    cat "$DATASET/README.md"
}

cmd_check() {
    build_ok
    echo "build: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/m27-node" | cut -c1-16)"
    for ck_file in Cell.jsonl Series.csv; do
        [ -s "$DATASET/$ck_file" ] || die "no $ck_file in $DATASET: \`data\` writes it"
    done
    echo "dataset: $DATASET"
    no_bench_cluster
    roots_ok
}

# the side cluster's inventory: M23's hosts and cores, a node's memory NODE_MEMORY
inventory() {
    in_path=$1
    mkdir -p "$(dirname "$in_path")"
    cat > "$in_path" <<YAML
# M27's exit's side cluster on the lab, written by m27-exit-lab.sh: SeriesLab on M23's hosts and cores, a node's
# memory $NODE_MEMORY, every scan setting the product's default
name: m27
server: $BUILD/target/deploy/release/m27-node
ports:
  client: 12740
  peer: 12741
  control: 12742
replication_factor: 3
control_voters: 3
groups:
  bd795i:
    storage:
      latency: /optane/shoal-m27
    resources:
      cores: 6
      memory: $NODE_MEMORY
      control_core_shared: false
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-m27
    resources:
      cores: 5
      memory: $NODE_MEMORY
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

# one of the exit's admin commands, from its worktree's project, its deployments under $LAB alone
m27_cmd() {
    # shellcheck disable=SC2068
    (cd "$BUILD/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c $DRIVER_CPUS "$BUILD/target/deploy/release/m27" "$@")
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
    m27_cmd bench run -i "$LAB/inventories/m27.yml" --dataset "$DATASET" $cp_preload $cp_flags \
        --basic --label "$cp_label" --out "$cp_out" ${OVERWRITE:+--overwrite} || die "the capture $cp_label failed"
}

# every node restarted, so every row starts from its archives, and waited for: every member up with the control
# group's three voters, then a settle for its leaders to move
restart_settled() {
    echo "== $(date -u +%FT%TZ) restarting the cluster"
    m27_cmd restart -i "$LAB/inventories/m27.yml" || die "the cluster did not restart"
    rs_tries=0
    until m27_cmd status -i "$LAB/inventories/m27.yml" 2>/dev/null | grep -Eq 'voters 3 +learners [0-9]+ +up 3 '; do
        rs_tries=$((rs_tries + 1)); [ $rs_tries -lt 300 ] || die "the cluster was not up five minutes after its restart"
        sleep 1
    done
    sleep $SETTLE
}

# the side cluster taken down, whichever way a round ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    m27_cmd destroy -i "$LAB/inventories/m27.yml" --yes
    CURRENT=
}

# the cluster bootstrapped fresh from its inventory
bootstrap() {
    inventory "$LAB/inventories/m27.yml"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster"
    CURRENT=m27
    m27_cmd bootstrap -i "$LAB/inventories/m27.yml" || die "the cluster did not bootstrap"
}

# one round: the load, a restart, the cell beside ordered reads of Series' entries and of its rows, the ordered kind
# alone, and alone again after a restart
round() {
    rd=m27-r$1
    bootstrap
    capture "$rd-load" "$LOAD" "$LOAD_PRELOAD"
    restart_settled
    capture "$rd-entries" "$COMMON $TIMES --events none,scan --event-table Series" "$LATER"
    capture "$rd-rows" "$COMMON $TIMES --events scan --event-table Series --order-rows" "$LATER"
    capture "$rd-alone" "$ALONE --duration $ORDER_SECS --warmup 0" "$LATER"
    restart_settled
    capture "$rd-fresh" "$ALONE --duration $ORDER_SECS --warmup 0" "$LATER"
    teardown
}

cmd_run() {
    [ -s "$DATASET/Series.csv" ] || die "no dataset at $DATASET: \`data\` writes it"
    build_ok
    [ -n "${QUICK:-}" ] && ROUNDS=1
    mkdir -p "$LAB/captures" "$LAB/inventories"
    no_bench_cluster
    hold
    CURRENT=
    trap 'teardown; restore' EXIT
    trap 'exit 143' INT TERM
    rn_round=$ROUND_FROM
    while [ "$rn_round" -le "$ROUNDS" ]; do
        round "$rn_round"
        rn_round=$((rn_round + 1))
    done
    echo "== $(date -u +%FT%TZ) done"
}

cmd_start() {
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/m27-exit-lab.sh"
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306), with a user unit's open
    # files raised past its soft 1024
    sudo systemd-run --unit=m27-exit --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=BUILD="$BUILD" --setenv=ROUNDS="$ROUNDS" \
        --setenv=ROUND_FROM="$ROUND_FROM" --setenv=DATASET="$DATASET" --setenv=CELL_DATASET="$CELL_DATASET" \
        --setenv=NODE_MEMORY="$NODE_MEMORY" --setenv=QUICK="${QUICK:-}" --setenv=OVERWRITE="${OVERWRITE:-}" \
        --setenv=ORDER_SECS="$ORDER_SECS" --setenv=EVENT_TIMEOUT="$EVENT_TIMEOUT" --setenv=STREAMS="$STREAMS" \
        --setenv=SEQS="$SEQS" \
        sh -c "exec sh $LAB/run/m27-exit-lab.sh run >> $LAB/run/m27.log 2>&1"
    echo "started m27-exit; tail -f $LAB/run/m27.log"
}

cmd_stop() {
    st_main=$(systemctl show m27-exit -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "m27-exit is not running"
    # the script, then the bench under it, so its trap puts the hosts back once the bench exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_bench in $st_child $(pgrep -P "$st_child"); do
            kill -INT "$st_bench" 2>/dev/null
        done
    done
    st_tries=0
    while [ "$(systemctl show m27-exit -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "m27-exit is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/m27.log"
}

cmd_status() {
    systemctl show m27-exit -p ActiveState --value
    grep '^== ' "$LAB/run/m27.log" 2>/dev/null | tail -n 5
}

# every capture slimmed into the results by the exit's build, the cell's series kept beside a listing
cmd_fetch() {
    mkdir -p "$OUT/captures"
    # absolute, since the admin program runs from the worktree's project
    fe_out=$(cd "$OUT/captures" && pwd)
    for dir in "$LAB"/captures/m27-*/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        case $name in
            *-entries | *-rows)
                m27_cmd bench slim "$dir" --keep-series rw50/b1/scan -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
            *) m27_cmd bench slim "$dir" -o "$fe_out/$name.json" > /dev/null || die "$name did not slim" ;;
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
