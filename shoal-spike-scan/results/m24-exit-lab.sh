#!/bin/sh
# M24's exit on the lab (docs/src/future-work/scans/m24-exit.md): a client's scan over the wire to
# one standalone node, the reference cell on the scan's own client and link.
#
# The node is `m24-node` on titan, the product's standalone node writing its own figures each
# second, in a transient unit as the user `shoal`, its roots under ROOT alone, a principal
# required and granted `all`; the driver is `m24-exit` on europa over the lab's 1 GbE. Both are
# built for znver1 in a clean worktree at the commit, one build, and every capture keeps their
# sha256. A round is a node made fresh and loaded, then:
#
#   - the resident arms, with no restart, so the tagged rows are still resident: the cell beside a
#     scan in rows and in partitions. A resident row is not paced, so these are the arms the link
#     can fill in (X20's rounds carrying rows);
#   - the archived arms, the node restarted and settled before each: the cell alone over the same
#     windows (the control), and beside a scan in rows, in partitions, filtered and projected;
#   - the scans alone, the node restarted before each: rows, partitions, filtered, projected, and
#     rows again at one stream a shard.
#
# The archived arms' order reverses by round. Every cell arm warms WARMUP seconds before its first
# window (Resolved #351: a 970 EVO's flush changes about 75 s into synced writes). Both hosts are
# sampled each second (m24-exit-sample.sh), titan's pinned to SAMPLER_CPU.
#
# Two more kinds of round came with item 390's cure, a scan's answers paced by a share of their
# link (F147, docs/src/future-work/scans/link-pace.md):
#
#   - PACE_ONLY=1 sweeps the share: for each of SHARES (tag=value, `none=null` for no pace) a node
#     made fresh with `scans.link_share: <value>` and loaded, and the cell beside a scan of its
#     resident rows; then the cell alone on a node made fresh and loaded (the round's control). A
#     tag beginning `other` (`other25=25%`) is the cell driven from OTHER_HOST beside a scan from
#     europa at that share, so a rise the share does not explain is placed on the node or on the
#     scanning client's host; `projected` and `filtered` are the cell beside a projected or filtered
#     scan of the resident rows, every row read and encoded by the node and almost nothing sent, so
#     the node's own work is told from its sending. The shares' order reverses by round.
#   - CONFIRM=1 is the exit's resident half again at the node's default share, and another client's
#     cell: a node made fresh and loaded, then, their order alternating by round, the cell beside a
#     resident scan in rows and in partitions, the cell alone (the control), a resident scan alone,
#     and the cell driven from OTHER_HOST (hyperion) beside a resident scan from europa, started
#     together by the wall's clock; in the rounds up to EXTRA_ROUNDS the archived control and the
#     cell beside an archived scan in rows too. OTHER_HOST is held, snapshotted and put back as the
#     other hosts are, and its stage removed on every way out. Since item 391 a round runs the
#     scan's twin too, the cell alone beside a paced bulk flow of CONFIRM_BULK bytes a second (the
#     default share's quarter of the gigabit) from the node's host, which W7's read clause is
#     judged against (docs/src/future-work/scans/link-pace.md).
#
# An item of SHARES whose share is `cell` is the cell alone on a node made fresh, under what its
# options move. O178's two (docs/src/appendix/optimizations.md, its record in link-pace.md):
#
#   - `rto=<duration>` renders `networking.rto_min: <duration>`, the minimum retransmission timeout a
#     client's connection holds until it carries an object; `0ms` leaves the kernel's 200 ms;
#   - `quickack=1` gives europa a host route to the node with `quickack 1` for the arm, so the client
#     acknowledges every answer at once rather than after its delayed ACK; the route is removed after
#     the arm and on every way out, and the snapshot names it so `verify` finds one left behind.
#
# Two more options of any item, O180's (docs/src/appendix/optimizations.md, a paced resident scan's
# long encode steps), each started once the arm's node is loaded and stopped after the arm and on every
# way out, neither changing anything on the host:
#
#   - `alloctrace=1` traces what the allocator does to the shards (`o180-alloc.bt`, pinned to the
#     sampler's cpu): the node's madvise, munmap and mmap calls on the shards' cpus, the TLB shootdowns
#     those cpus take, and the node's faults on them, its lines kept as <label>.alloc. Never beside
#     `trace=1` or `stepstrace=1` in one arm;
#   - `stepstrace=1` traces what the kernel did inside each of the shards' long steps (`o180-steps.bt`,
#     pinned to the sampler's cpu): each step's interrupts, softirqs, faults, system calls and time off its
#     cpu, and the time its thread spent since its last step, its lines kept as <label>.steps;
#   - `perf=1` counts the shards' cpus each second (`perf stat -C $SHARD_CPUS -A -I 1000`, PERF_EVENTS,
#     pinned to the sampler's cpu), its lines kept as <label>.perf after a first line of the wall's time
#     it started at;
#   - `freestrace=1` (O230) traces what empties the pages the shards' allocator later hands back to the
#     kernel (`o230-frees.bt`, pinned to the sampler's cpu): the pages a thread's own free emptied, the
#     blocks freed by a thread that does not own them, and the pages handed back to their segments, each by
#     its stack and by its block size, its lines kept as <label>.frees. Its stacks need a build with frame
#     pointers (RUSTFLAGS_EXTRA and CFLAGS below). Never beside another trace in one arm.
#
# O230's two settings of a whole run, each left unset by every run before it:
#
#   - ALLOC=node runs every node at a deployed node's allocator setting: beside the purge delay, the purge
#     budget and the heap's collection at mimalloc's ceiling every unit shoaladm renders has set since
#     2026-12-19 (MIMALLOC_PURGE_BUDGET=50 and MIMALLOC_GENERIC_COLLECT=1000000, shoaladm/src/deploy/unit.rs's
#     ALLOCATOR_PURGE_BUDGET_US and ALLOCATOR_GENERIC_COLLECT). Unset, the node runs at mimalloc's own;
#   - RUSTFLAGS_EXTRA is added to `build`'s RUSTFLAGS after `-C target-cpu=znver1`, as
#     `-C force-frame-pointers=yes` for `freestrace=1`'s stacks, with CFLAGS=-fno-omit-frame-pointer
#     reaching mimalloc's C from the environment. The flags a build was made with are kept beside its
#     programs, and a run names them.
#
# And X39's pre-check (docs/src/future-work/scans/spikes.md#x39-the-next-cursor-sent-ahead-priced):
#
#   - STREAMS_ONLY=1 runs a scan alone at one and two streams a shard: a node made fresh at the
#     default scan settings and loaded, then a scan of its resident rows at each count, their order
#     alternating by round, and a scan of its archived rows at each, the node restarted before each,
#     in the other order. Nothing of the cell runs.
#   - AHEAD_ONLY=1 is X39's A/B, the next cursor sent ahead off and on: a node made fresh and loaded,
#     then a scan of its resident rows alone at one and two streams a shard each way, the cell beside
#     a resident scan as the client is today (two streams, off), at two streams with the ahead and at
#     one with it, and a scan of its archived rows alone at each count each way, the node restarted
#     before each. The sides' order reverses by round. It runs only on a build of 147c6f68: X39 was
#     measured, not taken, and the client's ahead and the driver's --ahead were reverted after it
#     (docs/src/future-work/scans/cursor-sent-ahead.md).
#
# And O182's A/B (docs/src/appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard),
# a client's default of one scan stream a shard, on any build since the driver names its streams:
#
#   - ONE_STREAM_ONLY=1 makes a node fresh and loads it, then runs a scan of its resident rows alone at
#     one and two streams a shard, their order alternating by round; the cell beside a resident scan at
#     each count and the cell alone between them, their order alternating too; and a scan of its
#     archived rows alone at each count, the node restarted before each, in the other order. Every arm
#     names its streams, so no arm moves with the client's default. Its captures are read by
#     `x39-report.py o182`, its rule and predictions in shoal-spike-scan/results/o182/predictions.md.
#
# And O188's A/B/C (docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond),
# a resident partition's encode step on its loop, sides of builds of their own:
#
#   - AB_ORDER (`A B C`) with PACE_ONLY=1 runs every item of SHARES on each side in turn, AB_ORDER rotated by
#     the round so each side takes each place, then the control once on the first side. A side is a worktree
#     of its own (AB_A, AB_B, AB_C, each BUILD unless named), built by `build` with BUILD naming it and
#     BUILD_AT its commit; its node program is staged on the node, stopped, before its arms, and each arm's
#     tag carries the side's letter (`p25A`, `projectedB`), which the report keeps apart as it keeps tags.
#
#   sh shoal-spike-scan/results/m24-exit-lab.sh snapshot    # both hosts' state, before anything
#   sh shoal-spike-scan/results/m24-exit-lab.sh build       # the worktree at HEAD, znver1
#   sh shoal-spike-scan/results/m24-exit-lab.sh check       # the build, the hosts, the clocks
#   QUICK=1 sh shoal-spike-scan/results/m24-exit-lab.sh start   # one round, short windows, few rows
#   sh shoal-spike-scan/results/m24-exit-lab.sh start       # ROUNDS rounds; then status, stop
#   sh shoal-spike-scan/results/m24-exit-lab.sh fetch       # the captures and the report into OUT
#   sh shoal-spike-scan/results/m24-exit-lab.sh verify      # both hosts against their snapshots
#
# titan's and europa's tmdb nodes, their maintenance timers and their governors are held for the
# whole run and put back on every way out; the node's unit is stopped and ROOT and its password
# removed on every way out too. Every change is recorded in m24-exit-host-changes.txt. Never edit
# this file while a run's unit runs: `start` runs a copy of it. Never point ROOT at anything but a
# directory of this run's own: it is removed whole.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/m24-exit}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/m24-exit}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
BUILD=${BUILD:-$LAB/wt}
BIN=$BUILD/target/deploy/release
# the commit `build` builds its worktree at, the repository's HEAD unless named, so a side's is its own (O188)
BUILD_AT=${BUILD_AT:-}
# O188's sides: the order a round runs them in before it rotates, none for a run of one build, and each side's
# worktree
AB_ORDER=${AB_ORDER:-}
AB_A=${AB_A:-$BUILD}
AB_B=${AB_B:-$BUILD}
AB_C=${AB_C:-$BUILD}
SNAP=$LAB/snap
CAPS=$LAB/captures
CHANGES=$OUT/m24-exit-host-changes.txt
SAMPLER=${SAMPLER:-$REPO/shoal-spike-scan/results/m24-exit-sample.sh}
REPORT=${REPORT:-$REPO/shoal-spike-scan/results/m24-exit-report.py}
# the confirmation's other client, driving the cell from a host of its own
# the sweep's shares, a tag and the setting's value each; a tag beginning `other` is another
# client's cell beside a scan at that share, which says whether a scan's cost to the cell is the
# node's or the scanning client's own host's
SHARES=${SHARES:-none=null p125=12.5% p25=25% p50=50% p75=75% other25=25% projected=25% filtered=25%}
case " $SHARES " in *" other"*) SHARES_OTHER=1 ;; *) SHARES_OTHER= ;; esac
if [ -n "${CONFIRM:-}" ] || { [ -n "${PACE_ONLY:-}" ] && [ -n "$SHARES_OTHER" ]; }; then
    OTHER_HOST=${OTHER_HOST:-hyperion}
else
    OTHER_HOST=${OTHER_HOST:-}
fi
OTHER_CPUS=${OTHER_CPUS:-4-7}
OTHER_STAGE=/var/tmp/m24-exit-other
HOSTS="europa titan${OTHER_HOST:+ $OTHER_HOST}"
# the node's host, its address on the lab's network, its NIC, and the driver's
NODE_HOST=${NODE_HOST:-titan}
NODE_ADDR=${NODE_ADDR:-172.16.2.4}
NODE_NIC=${NODE_NIC:-enp3s0}
DRIVER_NIC=${DRIVER_NIC:-br0}
# the driver's address, which a bulk arm's flow is sent to, and the port its sink listens on (item 391)
DRIVER_ADDR=${DRIVER_ADDR:-172.16.2.10}
BULK_PORT=${BULK_PORT:-12700}
# the confirmation's twin, a bulk flow at the default share of titan's gigabit, 25% of 125 MB a second
CONFIRM_BULK=${CONFIRM_BULK:-31250000}
PORT=${PORT:-12600}
# the node's storage, removed whole on every way out, and where its program and files go
ROOT=${ROOT:-/xfs/shoal-m24-exit}
STAGE=/var/tmp/m24-exit
UNIT=m24-exit-node
# the node: five shards as titan's tmdb node has, and its memory
CORES=${CORES:-5}
NODE_MEMORY=${NODE_MEMORY:-6Gi}
# extra lines for the node's `scans:` section, every setting its default when empty
SCANS=${SCANS:-}
# extra lines for the node's `resources:` section, and its allocator's purge delay, an arm's own in
# the sweep (item 391)
RESOURCES_EXTRA=${RESOURCES_EXTRA:-}
PURGE_DELAY=${PURGE_DELAY:-100}
# extra lines for the node's `networking:` section, an arm's own in the sweep (O178's `rto_min`)
NETWORKING_EXTRA=${NETWORKING_EXTRA:-}
# an arm's own variable for the node's environment, KEY=VALUE, none unless an item names one
NODE_ENV_EXTRA=${NODE_ENV_EXTRA:-}
# the allocator's setting beyond its purge delay for every node of the run (O230): `node` is a deployed
# node's, unset is mimalloc's own, as every run before O230 had
ALLOC=${ALLOC:-}
# what `build` adds to its RUSTFLAGS after the target cpu (O230's frame pointers), none unless named
RUSTFLAGS_EXTRA=${RUSTFLAGS_EXTRA:-}
# the programs' features (`stage-profile` for item 391's write stages), and whether the node writes
# each write's stages beside its figures, one in STAGE_SAMPLE kept, each shard handing them over
# every STAGE_FLUSH_AT so a node stopped after an arm loses none of its scan's
BUILD_FEATURES=${BUILD_FEATURES:-}
STAGES=${STAGES:-}
STAGE_SAMPLE=${STAGE_SAMPLE:-2}
STAGE_FLUSH_AT=${STAGE_FLUSH_AT:-256}
# the rows, the cell's depth and the windows
CELL_ROWS=${CELL_ROWS:-100000}
TAGGED_ROWS=${TAGGED_ROWS:-1000000}
DEPTH=${DEPTH:-16}
WARMUP=${WARMUP:-100}
BEFORE=${BEFORE:-60}
DURING=${DURING:-100}
AFTER=${AFTER:-30}
SETTLE=${SETTLE:-20}
ROUNDS=${ROUNDS:-8}
ROUND_FROM=${ROUND_FROM:-1}
# the rounds up to this one run the filtered and the projected scan beside the cell too; past it
# they run alone only, since beside the cell each reads its device as the unfiltered scan does
EXTRA_ROUNDS=${EXTRA_ROUNDS:-4}
# the cpus the driver runs on, clear of europa's own node's, and the sampler's on titan
DRIVER_CPUS=${DRIVER_CPUS:-12-15,28-31}
SAMPLER_CPU=${SAMPLER_CPU:-7}
# the node's shards' cpus as a mask, for an arm traced with `trace=1` (item 391): cpus 1 to 4 and 6
SHARD_MASK=${SHARD_MASK:-94}
# the same cpus as a list, for an arm counted with `perf=1` (O180), and what is counted on them: five
# events, within a Zen1 thread's six counters less the watchdog's one, so none is multiplexed
SHARD_CPUS=${SHARD_CPUS:-1-4,6}
PERF_EVENTS=${PERF_EVENTS:-cycles,cycles:k,instructions,l2_cache_req_stat.ic_dc_miss_in_l2,ls_l1_d_tlb_miss.all}
if [ -n "${QUICK:-}" ]; then
    ROUNDS=1; TAGGED_ROWS=200000; CELL_ROWS=20000; WARMUP=10; BEFORE=10; DURING=10; AFTER=5; SETTLE=5
fi

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it; europa is here
on() {
    host=$1; shift
    if [ "$host" = europa ]; then printf '%s\n' "$*" | sh -s; else printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s; fi
}

# append a line to the record of what was changed on the hosts
changed() {
    mkdir -p "$OUT"
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "m24-exit-lab: $*" >&2
    exit 1
}

# ---------------------------------------------------------------------------------------------
# a host's state, before and after

snapshot_host() {
    sn_host=$1; sn_label=$2
    sn_dir="$SNAP/$sn_host-$sn_label"
    mkdir -p "$sn_dir"
    on "$sn_host" "systemctl list-unit-files --state=enabled --no-legend --plain | awk '{print \$1}' | sort" > "$sn_dir/units-enabled.txt"
    on "$sn_host" "systemctl list-units --all --plain --no-legend 'shoal-*' 'm24-exit*' | awk '{print \$1, \$3}' | sort" > "$sn_dir/units-shoal.txt"
    on "$sn_host" "ls -d /xfs/shoal-m24* /optane/shoal-m24* $STAGE $OTHER_STAGE 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
    on "$sn_host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        cat /proc/sys/net/ipv4/tcp_slow_start_after_idle; ss -ltnH | grep -c ':$PORT '; \
        tc qdisc show dev \$(ip -o route get 172.16.2.1 | sed -n 's/.* dev \([^ ]*\).*/\1/p') root | awk '{print \$2}'; \
        sudo cat /sys/kernel/debug/sched/base_slice_ns; ip route show $NODE_ADDR/32" > "$sn_dir/state.txt"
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
    on "$NODE_HOST" "df -h / /xfs | tail -n 2"
    return $vf_status
}

# ---------------------------------------------------------------------------------------------
# the hosts held for a run, and put back

hold() {
    for h in $HOSTS; do
        [ -s "$LAB/governor-$h" ] || on "$h" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" > "$LAB/governor-$h"
        [ -s "$LAB/tmdb-$h" ] || on "$h" "systemctl is-active shoal-tmdb" > "$LAB/tmdb-$h"
        on "$h" "sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
            while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do sleep 10; done; \
            sudo cpupower frequency-set -g performance > /dev/null"
        changed "$h: shoal-tmdb, e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped; governor performance (was $(cat "$LAB/governor-$h"))"
    done
}

restore() {
    for h in $HOSTS; do
        [ -s "$LAB/governor-$h" ] || continue
        rs_was=$(cat "$LAB/governor-$h")
        on "$h" "sudo cpupower frequency-set -g $rs_was > /dev/null"
        # the tmdb node is started again only where it ran before the hold
        rs_tmdb=""
        [ "$(cat "$LAB/tmdb-$h" 2>/dev/null)" = active ] && rs_tmdb=" shoal-tmdb"
        on "$h" "sudo systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer$rs_tmdb"
        changed "$h: governor $rs_was; e2scrub_all.timer, fstrim.timer, apt-daily.timer, apt-daily-upgrade.timer${rs_tmdb:+ and shoal-tmdb} started"
        rm -f "$LAB/governor-$h" "$LAB/tmdb-$h"
    done
}

# ---------------------------------------------------------------------------------------------
# the build

build_ok() {
    [ -x "$BIN/m24-node" ] && [ -x "$BIN/m24-exit" ] || die "build the exit's programs in $BUILD first (\`build\`)"
    [ -z "$(git -C "$BUILD" status --porcelain --untracked-files=no)" ] || die "$BUILD has uncommitted changes"
    # and every side's, each its own worktree's (O188)
    for bo_side in $AB_ORDER; do
        bo_build=$(side_build "$bo_side")
        [ -x "$bo_build/target/deploy/release/m24-node" ] && [ -x "$bo_build/target/deploy/release/m24-exit" ] \
            || die "build side $bo_side's programs in $bo_build first (\`BUILD=$bo_build BUILD_AT=<commit> build\`)"
        [ -z "$(git -C "$bo_build" status --porcelain --untracked-files=no)" ] || die "$bo_build has uncommitted changes"
    done
}

# a side's worktree, by its letter (O188)
side_build() {
    case $1 in
        A) echo "$AB_A" ;;
        B) echo "$AB_B" ;;
        C) echo "$AB_C" ;;
        *) die "AB_ORDER names $1, which is no side" ;;
    esac
}

# a round's sides, AB_ORDER rotated by the round, so each side takes each place in turn (O188)
round_sides() {
    rs_count=$(echo $AB_ORDER | wc -w)
    rs_turns=$(( ($1 - 1) % rs_count ))
    # shellcheck disable=SC2086
    set -- $AB_ORDER
    while [ "$rs_turns" -gt 0 ]; do
        rs_first=$1; shift; set -- "$@" "$rs_first"
        rs_turns=$((rs_turns - 1))
    done
    echo "$@"
}

# a side's programs the run's: its driver here, and its node program staged on the node, stopped first and
# its program put in place by a rename, so a running program is never written over (O188)
side_use() {
    su_side=$1
    su_build=$(side_build "$su_side")
    BIN=$su_build/target/deploy/release
    node_down
    scp -q "$BIN/m24-node" "$NODE_HOST:/tmp/m24-exit-node" || die "side $su_side's node program did not copy"
    on "$NODE_HOST" "sudo install -o shoal -g shoal -m 755 /tmp/m24-exit-node $STAGE/m24-node.new && sudo mv $STAGE/m24-node.new $STAGE/m24-node && rm -f /tmp/m24-exit-node" \
        || die "side $su_side's node program was not staged"
    echo "== $(date -u +%FT%TZ) side $su_side, $(git -C "$su_build" rev-parse --short HEAD), $(sha256sum "$BIN/m24-node" | cut -c1-16)"
    changed "$NODE_HOST: side $su_side's node program staged in $STAGE"
}

# the exit's two programs built for the Zen1 node in a clean worktree at the repository's HEAD
cmd_build() {
    mkdir -p "$LAB"
    # the repository's HEAD, or the commit a side is built at (O188)
    bd_head=$(git -C "$REPO" rev-parse "${BUILD_AT:-HEAD}")
    if [ -d "$BUILD" ]; then
        git -C "$BUILD" checkout -q --detach "$bd_head" || die "the worktree could not move to $bd_head"
    else
        git -C "$REPO" worktree add -q --detach "$BUILD" "$bd_head" || die "no worktree at $BUILD"
    fi
    # the forks beside the repository, which the worktree names by the same relative paths
    for bd_fork in glommio openraft base2histogram libmimalloc-sys; do
        [ -e "$LAB/$bd_fork" ] || ln -s "$(dirname "$REPO")/$bd_fork" "$LAB/$bd_fork"
    done
    # the target cpu, and any flag a run names beside it (O230's frame pointers)
    bd_flags="-C target-cpu=znver1${RUSTFLAGS_EXTRA:+ $RUSTFLAGS_EXTRA}"
    (cd "$BUILD" && CARGO_TARGET_DIR="$BUILD/target/deploy" RUSTFLAGS="$bd_flags" \
        cargo build -q --release -p shoal-spike-scan --bin m24-node --bin m24-exit ${BUILD_FEATURES:+--features $BUILD_FEATURES}) \
        || die "the build failed"
    # the flags it was made with, kept beside its programs for a run to name
    echo "RUSTFLAGS='$bd_flags' CFLAGS='${CFLAGS:-}' CARGO_PROFILE_RELEASE_CODEGEN_UNITS='${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-}'" \
        > "$BUILD/target/deploy/m24-flags"
    echo "$bd_head"
    cat "$BUILD/target/deploy/m24-flags"
    sha256sum "$BIN/m24-node" "$BIN/m24-exit"
}

cmd_check() {
    build_ok
    [ -d "$SNAP/titan-before" ] || die "take a snapshot first (\`snapshot\`)"
    # the allocator's setting is a deployed node's or mimalloc's own (O230)
    case ${ALLOC:-} in ''|node) ;; *) die "ALLOC is node or unset, not $ALLOC" ;; esac
    # the node's root is this run's own and nothing else's, since it is removed whole
    case $ROOT in /xfs/shoal-m24-exit*) ;; *) die "ROOT must be under /xfs/shoal-m24-exit, not $ROOT" ;; esac
    on "$NODE_HOST" "[ ! -e $ROOT ]" || die "$NODE_HOST already has $ROOT: a run left it, look before removing it"
    [ "$(on "$NODE_HOST" "ss -ltnH | grep -c ':$PORT '")" = 0 ] || die "$NODE_HOST already listens on $PORT"
    [ "$(on "$NODE_HOST" "systemctl is-active $UNIT")" != active ] || die "$NODE_HOST already runs $UNIT"
    # room for a round's rows and its cell's inserts, and titan's own root not near full
    ck_used=$(on "$NODE_HOST" "df --output=pcent /xfs | tail -n 1 | tr -dc '0-9'")
    [ "${ck_used:-100}" -lt 60 ] || die "$NODE_HOST's /xfs is ${ck_used}% full"
    ck_used=$(on "$NODE_HOST" "df --output=pcent / | tail -n 1 | tr -dc '0-9'")
    [ "${ck_used:-100}" -lt 90 ] || die "$NODE_HOST's / is ${ck_used}% full"
    # the hosts' clocks, which the report joins the captures and the samples by, and the other
    # client's arms are started together by
    for ck_host in $NODE_HOST $OTHER_HOST; do
        ck_here=$(date +%s); ck_there=$(on "$ck_host" "date +%s")
        ck_skew=$((ck_here - ck_there)); [ "${ck_skew#-}" -le 1 ] || die "europa's and $ck_host's clocks are ${ck_skew}s apart"
    done
    if [ -n "$OTHER_HOST" ]; then
        on "$OTHER_HOST" "[ ! -e $OTHER_STAGE ]" || die "$OTHER_HOST already has $OTHER_STAGE: a run left it, look before removing it"
    fi
    # the node's host has what an arm's trace or count runs, and none is left running from a run before (O180)
    case " $SHARES " in *trace=1*|*perf=1*)
        on "$NODE_HOST" "command -v bpftrace > /dev/null && command -v perf > /dev/null" || die "$NODE_HOST has no bpftrace or perf"
        [ "$(on "$NODE_HOST" "pgrep -fc '[i]tem-391-fsync.bt|[o]180-alloc.bt|[o]180-steps.bt|^perf stat -C'; true")" = 0 ] \
            || die "$NODE_HOST already runs a trace or a count: a run left it, look before stopping it" ;;
    esac
    echo "check: the build is clean at $(git -C "$BUILD" rev-parse --short HEAD), $NODE_HOST is free, the clocks agree"
}

# ---------------------------------------------------------------------------------------------
# the node

# the node's configuration: standalone, a principal required, every scan setting its default
node_conf() {
    cat <<EOF
resources:
  cores: $CORES
  memory: $NODE_MEMORY
  node_memory: $NODE_MEMORY
$(printf '%s\n' "$RESOURCES_EXTRA" | tr ';' '\n' | sed '/^ *$/d; s/^ */  /')
networking:
  interface: $NODE_ADDR
  port: $PORT
$(printf '%s\n' "$NETWORKING_EXTRA" | tr ';' '\n' | sed '/^ *$/d; s/^ */  /')
auth:
  required: true
  users:
    exit: {password: $(cat "$LAB/run/exit.pw")}
    reader: {password: $(cat "$LAB/run/reader.pw")}
  grants:
    exit:
      tables:
        '*': [all]
    reader:
      tables:
        '*': [read]
storage:
  default:
    filesystem:
      latency_sensitive:
        path: $ROOT
      throughput_sensitive:
        path: $ROOT
tracing:
  level: Warn
EOF
    if [ -n "$SCANS" ]; then
        echo "scans:"
        printf '%s\n' "$SCANS" | tr ';' '\n' | sed 's/^ */  /'
    fi
}

# the node's program, its configuration and its root, made once a run
node_stage() {
    # two passwords of this run's own, kept out of every capture and removed with the run
    umask 077
    head -c 24 /dev/urandom | base64 | tr -d '/+=' > "$LAB/run/exit.pw"
    head -c 24 /dev/urandom | base64 | tr -d '/+=' > "$LAB/run/reader.pw"
    node_conf > "$LAB/run/shoal.yml"
    umask 022
    on "$NODE_HOST" "sudo rm -rf $STAGE && mkdir -p $STAGE/figures && chmod 755 $STAGE"
    scp -q "$BIN/m24-node" "$NODE_HOST:$STAGE/m24-node" || die "the node's program did not copy"
    scp -q "$LAB/run/shoal.yml" "$NODE_HOST:$STAGE/shoal.yml" || die "the node's configuration did not copy"
    # the configuration holds the passwords: the node's user alone reads it
    on "$NODE_HOST" "sudo chown -R shoal:shoal $STAGE && sudo chmod 600 $STAGE/shoal.yml"
    changed "$NODE_HOST: $STAGE made, the node's program and configuration in it"
}

# the node's configuration written again with the scan settings SCANS names now, before its next
# start: a share of the link is read once, as a node starts (F147)
node_reconf() {
    umask 077
    node_conf > "$LAB/run/shoal.yml"
    umask 022
    scp -q "$LAB/run/shoal.yml" "$NODE_HOST:/tmp/m24-exit-shoal.yml" || die "the node's configuration did not copy"
    on "$NODE_HOST" "sudo install -o shoal -g shoal -m 600 /tmp/m24-exit-shoal.yml $STAGE/shoal.yml && rm -f /tmp/m24-exit-shoal.yml"
}

# the other client's program and password on its host, made once a run
other_stage() {
    [ -n "$OTHER_HOST" ] || return 0
    on "$OTHER_HOST" "mkdir -p $OTHER_STAGE && chmod 700 $OTHER_STAGE"
    scp -q "$BIN/m24-exit" "$OTHER_HOST:$OTHER_STAGE/m24-exit" || die "the driver did not copy to $OTHER_HOST"
    scp -q "$LAB/run/exit.pw" "$OTHER_HOST:$OTHER_STAGE/exit.pw" || die "the password did not copy to $OTHER_HOST"
    on "$OTHER_HOST" "chmod 600 $OTHER_STAGE/exit.pw"
    changed "$OTHER_HOST: $OTHER_STAGE made, the driver and a password in it"
}

# the other client's stage gone, its password with it: every way out of a run
other_gone() {
    [ -n "$OTHER_HOST" ] || return 0
    on "$OTHER_HOST" "pkill -f '^$OTHER_STAGE/m24-exit' 2>/dev/null; rm -rf $OTHER_STAGE"
    changed "$OTHER_HOST: $OTHER_STAGE removed"
}

# an empty root for the node, whatever a round before left
node_wipe() {
    case $ROOT in /xfs/shoal-m24-exit*) ;; *) die "ROOT must be under /xfs/shoal-m24-exit, not $ROOT" ;; esac
    on "$NODE_HOST" "sudo rm -rf $ROOT && sudo mkdir -p $ROOT && sudo chown shoal:shoal $ROOT"
}

# how many times the node's log says it serves, a number whether the log is there or not
node_served() {
    on "$NODE_HOST" "cat $STAGE/node.log 2>/dev/null | grep -c SHOAL_NODE_SERVING; true"
}

# the node's allocator setting beyond its purge delay, as systemd-run's options (O230): a deployed node's
# purge budget and heap collection for ALLOC=node, from shoaladm/src/deploy/unit.rs's
# ALLOCATOR_PURGE_BUDGET_US and ALLOCATOR_GENERIC_COLLECT, and nothing when it is unset
alloc_env() {
    [ "${ALLOC:-}" = node ] || return 0
    printf '%s' "--setenv=MIMALLOC_PURGE_BUDGET=50 --setenv=MIMALLOC_GENERIC_COLLECT=1000000"
}

# start the node, its figures to a file named for what runs next, and wait until it serves
node_up() {
    nu_label=$1
    nu_seen=$(node_served)
    on "$NODE_HOST" "sudo systemd-run --quiet --unit=$UNIT --collect --uid=shoal --gid=shoal \
        -p LimitMEMLOCK=infinity -p LimitNOFILE=1048576 -p KillSignal=SIGTERM -p TimeoutStopSec=180 \
        -p WorkingDirectory=$STAGE -p StandardOutput=append:$STAGE/node.log -p StandardError=append:$STAGE/node.log \
        --setenv=MIMALLOC_PURGE_DELAY=$PURGE_DELAY $(alloc_env) ${NODE_ENV_EXTRA:+--setenv=$NODE_ENV_EXTRA} \
        ${STAGES:+--setenv=SHOAL_STAGE_SAMPLE=$STAGE_SAMPLE --setenv=SHOAL_STAGE_FLUSH_AT=$STAGE_FLUSH_AT} \
        $STAGE/m24-node --conf $STAGE/shoal.yml --figures $STAGE/figures/$nu_label.jsonl \
        ${STAGES:+--stages $STAGE/figures/$nu_label.stages}" || die "the node's unit did not start"
    nu_tries=0
    while [ "$(node_served)" = "$nu_seen" ]; do
        nu_tries=$((nu_tries + 1))
        [ $nu_tries -lt 300 ] || die "the node did not serve within five minutes ($nu_label)"
        [ "$(on "$NODE_HOST" "systemctl show $UNIT -p ActiveState --value")" = active ] \
            || die "the node's unit ended before it served ($nu_label): $(on "$NODE_HOST" "tail -n 5 $STAGE/node.log")"
        sleep 1
    done
}

# stop the node cleanly and wait until its unit is gone
node_down() {
    on "$NODE_HOST" "sudo systemctl stop $UNIT 2>/dev/null; \
        while [ \"\$(systemctl show $UNIT -p ActiveState --value)\" = deactivating ]; do sleep 1; done; true"
}

# the node gone, its root, its program and its passwords with it: every way out of a run
node_gone() {
    node_down
    case $ROOT in /xfs/shoal-m24-exit*) on "$NODE_HOST" "sudo rm -rf $ROOT" ;; esac
    # the node's log and figures are kept beside the captures before the stage is removed
    mkdir -p "$CAPS/node"
    scp -q "$NODE_HOST:$STAGE/node.log" "$CAPS/node/node-$(date -u +%FT%H%M%SZ).log" 2>/dev/null
    on "$NODE_HOST" "sudo rm -rf $STAGE"
    rm -f "$LAB/run/exit.pw" "$LAB/run/reader.pw" "$LAB/run/shoal.yml"
    changed "$NODE_HOST: $UNIT stopped; $ROOT and $STAGE removed"
}

# ---------------------------------------------------------------------------------------------
# the samplers

samplers_start() {
    ss_round=$1
    ss_deadline=$(($(date +%s) + 14400))
    ssh -o BatchMode=yes "$NODE_HOST" taskset -c "$SAMPLER_CPU" sh -s -- "$ss_deadline" "$PORT" "$NODE_NIC" \
        < "$LAB/run/m24-exit-sample.sh" > "$CAPS/r$ss_round-samples-$NODE_HOST.log" 2>/dev/null &
    echo $! > "$LAB/run/sampler-titan.pid"
    taskset -c 0 sh "$LAB/run/m24-exit-sample.sh" "$ss_deadline" "$PORT" "$DRIVER_NIC" \
        > "$CAPS/r$ss_round-samples-europa.log" 2>/dev/null &
    echo $! > "$LAB/run/sampler-europa.pid"
}

samplers_stop() {
    for ss_pid in "$LAB/run/sampler-titan.pid" "$LAB/run/sampler-europa.pid"; do
        [ -s "$ss_pid" ] && kill "$(cat "$ss_pid")" 2>/dev/null
        rm -f "$ss_pid"
    done
    # the remote loop ends when its output closes, at its next line
    wait 2>/dev/null
}

# ---------------------------------------------------------------------------------------------
# the driver and the rounds

driver() {
    dr_command=$1; shift
    taskset -c "$DRIVER_CPUS" "$BIN/m24-exit" "$dr_command" --addr "$NODE_ADDR:$PORT" --user exit \
        --password-file "$LAB/run/exit.pw" "$@"
}

# one arm: its label, its way, then any of `alone`, `resident`, `streams=<n>`, `repeat=<secs>` and
# `page=<rows>/<answer bytes>`
arm() {
    ar_label=$1; ar_way=$2; shift 2
    ar_flags=""
    for ar_flag in "$@"; do
        case $ar_flag in
            streams=*) ar_flags="$ar_flags --streams ${ar_flag#streams=}" ;;
            repeat=*) ar_flags="$ar_flags --repeat-for ${ar_flag#repeat=}" ;;
            page=*) ar_page=${ar_flag#page=}
                ar_flags="$ar_flags --page-rows ${ar_page%/*} --page-bytes ${ar_page#*/}" ;;
            *) ar_flags="$ar_flags --$ar_flag" ;;
        esac
    done
    ARM_INDEX=$((ARM_INDEX + 1))
    echo "== $(date -u +%FT%TZ) $ar_label"
    # shellcheck disable=SC2086
    driver run --way "$ar_way" --label "$ar_label" --out "$CAPS/$ar_label.json" --arm-index "$ARM_INDEX" \
        --cell-rows "$CELL_ROWS" --tagged-rows "$TAGGED_ROWS" --depth "$DEPTH" \
        --warmup "$WARMUP" --before "$BEFORE" --during "$DURING" --after "$AFTER" $ar_flags \
        || echo "!! $ar_label failed: its capture, if any, is kept"
}

# the node stopped and started again, so nothing is resident, then left to settle
restarted() {
    rt_label=$1
    node_down
    node_up "$rt_label"
    sleep "$SETTLE"
}

round() {
    rd=$1
    echo "== $(date -u +%FT%TZ) round $rd"
    ARM_INDEX=0
    node_down
    node_wipe
    node_up "r$rd-fresh"
    samplers_start "$rd"
    # the load, timed by the driver
    driver load --cell-rows "$CELL_ROWS" --tagged-rows "$TAGGED_ROWS" > "$CAPS/r$rd-load.json" || die "round $rd's load failed"
    cat "$CAPS/r$rd-load.json"
    sleep "$SETTLE"
    # the resident arms, with no restart between the load and them, their order by round
    if [ $((rd % 2)) -eq 1 ]; then rd_res="rows partitions"; else rd_res="partitions rows"; fi
    for rd_way in $rd_res; do
        arm "r$rd-res-$rd_way" "$rd_way" resident
    done
    # the archived arms, the node restarted before each, their order reversed by round
    if [ "$rd" -le "$EXTRA_ROUNDS" ]; then rd_extra="filtered projected"; rd_artxe="projected filtered"
    else rd_extra=""; rd_artxe=""; fi
    if [ $((rd % 2)) -eq 1 ]; then rd_arms="cell rows partitions $rd_extra"
    else rd_arms="$rd_artxe partitions rows cell"; fi
    for rd_way in $rd_arms; do
        restarted "r$rd-arc-$rd_way"
        arm "r$rd-arc-$rd_way" "$rd_way"
    done
    # the scans alone, the node restarted before each
    for rd_way in rows partitions filtered projected; do
        restarted "r$rd-alone-$rd_way"
        arm "r$rd-alone-$rd_way" "$rd_way" alone
    done
    # and rows alone at one stream a shard, under the eight pages a connection serves (item 386)
    restarted "r$rd-alone-rows1"
    arm "r$rd-alone-rows1" rows alone streams=1
    samplers_stop
    # the node's own figures of the round, then the node and its rows gone
    node_down
    mkdir -p "$CAPS/figures"
    scp -q "$NODE_HOST:$STAGE/figures/r$rd-*.jsonl" "$CAPS/figures/" || echo "!! round $rd's figures did not copy"
    on "$NODE_HOST" "sudo rm -f $STAGE/figures/r$rd-*.jsonl; df --output=pcent / /xfs | tail -n 2 | tr '\n' ' '"; echo
}

# X39's pre-check: a scan alone at one and two streams a shard, resident and then archived
round_streams() {
    rs=$1
    echo "== $(date -u +%FT%TZ) round $rs"
    samplers_start "$rs"
    fresh_node "r$rs-fresh"
    # resident, with no restart, so the rows are still in memory; the order by round
    if [ $((rs % 2)) -eq 1 ]; then rs_order="2 1"; rs_back="1 2"; else rs_order="1 2"; rs_back="2 1"; fi
    for rs_n in $rs_order; do
        arm "r$rs-res-s$rs_n" rows alone resident "streams=$rs_n"
    done
    # archived, the node restarted before each, in the other order
    for rs_n in $rs_back; do
        restarted "r$rs-arc-s$rs_n"
        arm "r$rs-arc-s$rs_n" rows alone "streams=$rs_n"
    done
    samplers_stop
    round_figures "$rs"
}

# X39's A/B: the next cursor sent ahead off and on, alone and beside the cell
round_ahead() {
    ra=$1
    echo "== $(date -u +%FT%TZ) round $ra"
    samplers_start "$ra"
    fresh_node "r$ra-fresh"
    if [ $((ra % 2)) -eq 1 ]; then ra_sides="off on"; ra_cells="s2-off s2-on s1-on"
    else ra_sides="on off"; ra_cells="s1-on s2-on s2-off"; fi
    # resident, with no restart, so the rows are still in memory
    for ra_n in 1 2; do
        for ra_side in $ra_sides; do
            ra_flag=""; [ "$ra_side" = on ] && ra_flag=ahead
            # shellcheck disable=SC2086
            arm "r$ra-res-s$ra_n-$ra_side" rows alone resident "streams=$ra_n" $ra_flag
        done
    done
    # the cell beside a resident scan: as today, at two streams with the ahead, at one with it
    for ra_cell in $ra_cells; do
        ra_n=${ra_cell%-*}; ra_flag=""; [ "${ra_cell#*-}" = on ] && ra_flag=ahead
        # shellcheck disable=SC2086
        arm "r$ra-cell-$ra_cell" rows resident "streams=${ra_n#s}" $ra_flag
    done
    # archived, the node restarted before each
    for ra_n in 2 1; do
        for ra_side in $ra_sides; do
            ra_flag=""; [ "$ra_side" = on ] && ra_flag=ahead
            restarted "r$ra-arc-s$ra_n-$ra_side"
            # shellcheck disable=SC2086
            arm "r$ra-arc-s$ra_n-$ra_side" rows alone "streams=$ra_n" $ra_flag
        done
    done
    samplers_stop
    round_figures "$ra"
}

# O182's A/B: a scan alone at one and two streams a shard, resident and archived, and the cell beside a
# resident scan at each count and alone, every arm naming its streams
round_one_stream() {
    ro=$1
    echo "== $(date -u +%FT%TZ) round $ro, O182's"
    samplers_start "$ro"
    fresh_node "r$ro-fresh"
    # each block's order alternating by round, the archived scans in the resident ones' other order
    if [ $((ro % 2)) -eq 1 ]; then ro_order="2 1"; ro_back="1 2"; ro_cells="s2 alone s1"
    else ro_order="1 2"; ro_back="2 1"; ro_cells="s1 alone s2"; fi
    # resident, with no restart, so the rows are still in memory
    for ro_n in $ro_order; do
        arm "r$ro-res-s$ro_n" rows alone resident "streams=$ro_n"
    done
    # the cell beside a resident scan at each count, and the cell alone between them, its control
    for ro_cell in $ro_cells; do
        case $ro_cell in
            alone) arm "r$ro-cell-alone" cell resident ;;
            *) arm "r$ro-cell-$ro_cell" rows resident "streams=${ro_cell#s}" ;;
        esac
    done
    # archived, the node restarted before each so nothing is resident
    for ro_n in $ro_back; do
        restarted "r$ro-arc-s$ro_n"
        arm "r$ro-arc-s$ro_n" rows alone "streams=$ro_n"
    done
    samplers_stop
    round_figures "$ro"
}

# a node made fresh with the scan settings SCANS names now, and loaded; its figures under a label
fresh_node() {
    fn_label=$1
    node_down
    node_reconf
    node_wipe
    node_up "$fn_label"
    ARM_INDEX=0
    driver load --cell-rows "$CELL_ROWS" --tagged-rows "$TAGGED_ROWS" > "$CAPS/$fn_label-load.json" || die "$fn_label's load failed"
    cat "$CAPS/$fn_label-load.json"
    sleep "$SETTLE"
}

# the round's figures copied beside its captures, the node stopped first
round_figures() {
    rf_round=$1
    node_down
    mkdir -p "$CAPS/figures"
    scp -q "$NODE_HOST:$STAGE/figures/r$rf_round-*.jsonl" "$CAPS/figures/" || echo "!! round $rf_round's figures did not copy"
    if [ -n "$STAGES" ]; then
        scp -q "$NODE_HOST:$STAGE/figures/r$rf_round-*.stages" "$CAPS/figures/" || echo "!! round $rf_round's stages did not copy"
    fi
    on "$NODE_HOST" "sudo rm -f $STAGE/figures/r$rf_round-*.jsonl $STAGE/figures/r$rf_round-*.stages; df --output=pcent / /xfs | tail -n 2 | tr '\n' ' '"; echo
}

# the node's NIC's root qdisc set for an arm (item 391), recorded; `default` puts back the host's own
# (the kernel's net.core.default_qdisc, which `tc qdisc del` restores), which every way out does
qdisc_set() {
    qs_kind=$1
    if [ "$qs_kind" = default ]; then
        on "$NODE_HOST" "sudo tc qdisc del dev $NODE_NIC root 2>/dev/null; true"
        [ -f "$LAB/run/qdisc-changed" ] && changed "$NODE_HOST: $NODE_NIC's root qdisc put back to the host's default"
        rm -f "$LAB/run/qdisc-changed"
    else
        on "$NODE_HOST" "sudo tc qdisc replace dev $NODE_NIC root $qs_kind" || die "$NODE_HOST refused qdisc $qs_kind"
        touch "$LAB/run/qdisc-changed"
        changed "$NODE_HOST: $NODE_NIC's root qdisc $qs_kind"
    fi
}

# europa's route to the node set to acknowledge every segment at once for an arm (O178), or put back:
# a host route of its own, by the device and source the subnet's route gives, so taking it away leaves
# the subnet's route as it was; `default` removes the one a run made, as every way out does, and never
# a host route the run did not make
quickack_set() {
    qa_kind=$1
    if [ "$qa_kind" = default ]; then
        if [ -f "$LAB/run/quickack-changed" ]; then
            sudo ip route del "$NODE_ADDR/32" 2>/dev/null
            changed "europa: the host route to $NODE_ADDR with quickack removed"
        fi
        rm -f "$LAB/run/quickack-changed"
    else
        # a host route already there is someone's: never replace or remove it
        [ -z "$(ip route show "$NODE_ADDR/32")" ] || die "europa already has a host route to $NODE_ADDR"
        # the device and source address the subnet's route reaches the node by
        qa_route=$(ip -o route get "$NODE_ADDR")
        qa_dev=$(printf '%s\n' "$qa_route" | sed -n 's/.* dev \([^ ]*\).*/\1/p')
        qa_src=$(printf '%s\n' "$qa_route" | sed -n 's/.* src \([^ ]*\).*/\1/p')
        [ -n "$qa_dev" ] && [ -n "$qa_src" ] || die "europa's route to $NODE_ADDR names no device or source: $qa_route"
        # recorded before it is made, so a way out between the two still removes it
        touch "$LAB/run/quickack-changed"
        sudo ip route add "$NODE_ADDR/32" dev "$qa_dev" src "$qa_src" quickack 1 \
            || die "europa refused a host route to $NODE_ADDR with quickack"
        changed "europa: a host route to $NODE_ADDR by $qa_dev from $qa_src with quickack 1"
    fi
}

# an arm traced on the node's host by a bpftrace script of this directory, pinned to the sampler's cpu,
# its lines kept beside the arm's capture as <label>.<ext>. `item-391-fsync.bt` (item 391's insert part,
# `trace=1`, `.trace`) times every fdatasync in the kernel and from its ring's submission to its
# completion, and the run delay of the io-wq workers and kworkers on the shards' cpus; `o180-alloc.bt`
# (O180, `alloctrace=1`, `.alloc`) what the allocator does to the shards; `o180-steps.bt` (O180,
# `stepstrace=1`, `.steps`) what the kernel did inside each of the shards' long steps
# Its compiler's warnings are left out, so a trace's file holds its lines alone
trace_start() {
    ts_label=$1; ts_script=${2:-item-391-fsync.bt}; ts_ext=${3:-trace}
    # what a trace takes after its seconds: `o230-frees.bt` a gap it leaves unused and the node's program,
    # which its probes attach to
    ts_more=""
    [ "$ts_script" = o230-frees.bt ] && ts_more="0 $STAGE/m24-node"
    ts_pid=$(on "$NODE_HOST" "systemctl show $UNIT -p MainPID --value")
    [ -n "$ts_pid" ] && [ "$ts_pid" != 0 ] || die "the node has no pid to trace ($ts_label)"
    scp -q "$REPO/shoal-spike-scan/results/$ts_script" "$NODE_HOST:/tmp/$ts_script" \
        || die "the trace did not copy"
    ssh -o BatchMode=yes "$NODE_HOST" "sudo taskset -c $SAMPLER_CPU bpftrace -q --no-warnings /tmp/$ts_script $ts_pid $SHARD_MASK \
        $((WARMUP + BEFORE + DURING + AFTER + 60)) $ts_more" > "$CAPS/$ts_label.$ts_ext" 2>&1 &
    echo $! > "$LAB/run/trace.pid"
    # its probes attached before the arm's driver starts
    sleep 10
}

# the trace stopped, wherever it is, and its script removed: after a traced arm and on every way out
trace_stop() {
    on "$NODE_HOST" "sudo pkill -INT -f '[i]tem-391-fsync.bt|[o]180-alloc.bt|[o]180-steps.bt|[o]230-frees.bt'; \
        rm -f /tmp/item-391-fsync.bt /tmp/o180-alloc.bt /tmp/o180-steps.bt /tmp/o230-frees.bt; true"
    if [ -s "$LAB/run/trace.pid" ]; then
        wait "$(cat "$LAB/run/trace.pid")" 2>/dev/null
        rm -f "$LAB/run/trace.pid"
    fi
}

# the shards' cpus counted each second for an arm (O180), by `perf stat` pinned to the sampler's cpu:
# PERF_EVENTS on each of SHARD_CPUS, every cpu apart, kept beside the arm's capture as <label>.perf
# after a first line `wall <unix seconds>` read as it starts, which its intervals count from
perf_start() {
    pf_label=$1
    ssh -o BatchMode=yes "$NODE_HOST" "echo wall \$(date +%s.%N); exec sudo taskset -c $SAMPLER_CPU perf stat -C $SHARD_CPUS -A \
        -x, -I 1000 -e $PERF_EVENTS -- sleep $((WARMUP + BEFORE + DURING + AFTER + 60)) 2>&1" > "$CAPS/$pf_label.perf" 2>&1 &
    echo $! > "$LAB/run/perf.pid"
    # counting before the arm's driver starts
    sleep 2
}

# the count stopped, wherever it is: after a counted arm and on every way out
perf_stop() {
    on "$NODE_HOST" "sudo pkill -INT -f '^perf stat -C $SHARD_CPUS' 2>/dev/null; true"
    if [ -s "$LAB/run/perf.pid" ]; then
        wait "$(cat "$LAB/run/perf.pid")" 2>/dev/null
        rm -f "$LAB/run/perf.pid"
    fi
}

# the node's host's EEVDF base slice set for an arm (item 391's insert part), recorded: the host's own
# value is kept once in the run's directory and `default` puts it back, which every way out does. A
# woken thread waits out the slice of the one running on its cpu, so a shorter one lets a shard's io-wq
# worker in sooner
slice_set() {
    sl_ns=$1
    sl_path=/sys/kernel/debug/sched/base_slice_ns
    if [ "$sl_ns" = default ]; then
        [ -s "$LAB/run/slice-orig" ] || return 0
        on "$NODE_HOST" "echo $(cat "$LAB/run/slice-orig") | sudo tee $sl_path > /dev/null" \
            || echo "!! $NODE_HOST's base slice was not put back to $(cat "$LAB/run/slice-orig")"
        changed "$NODE_HOST: the scheduler's base slice put back to $(cat "$LAB/run/slice-orig") ns"
        rm -f "$LAB/run/slice-orig"
    else
        [ -s "$LAB/run/slice-orig" ] || on "$NODE_HOST" "sudo cat $sl_path" > "$LAB/run/slice-orig" \
            || die "$NODE_HOST's base slice could not be read"
        on "$NODE_HOST" "echo $sl_ns | sudo tee $sl_path > /dev/null" || die "$NODE_HOST refused a base slice of $sl_ns ns"
        changed "$NODE_HOST: the scheduler's base slice $sl_ns ns, from $(cat "$LAB/run/slice-orig")"
    fi
}

# every thread of the running node given a custom EEVDF slice (item 391's insert part), as each shard's
# executor would ask for one at its start and the io-wq workers it makes after would inherit it: no host
# change, gone with the node. Each thread's slice is kept beside the arm's capture as <label>.slices
node_slice() {
    ns_label=$1; ns_ns=$2
    ns_pid=$(on "$NODE_HOST" "systemctl show $UNIT -p MainPID --value")
    [ -n "$ns_pid" ] && [ "$ns_pid" != 0 ] || die "the node has no pid to set a slice on ($ns_label)"
    on "$NODE_HOST" "sudo taskset -c $SAMPLER_CPU chrt -a -o -T $ns_ns -p 0 $ns_pid > /dev/null" \
        || die "the node's threads refused a slice of $ns_ns ns"
    on "$NODE_HOST" "sudo taskset -c $SAMPLER_CPU sh -c 'cd /proc/$ns_pid/task && for t in *; do echo \$(cat \$t/comm) \$(grep -m1 se.slice \$t/sched); done'" \
        > "$CAPS/$ns_label.slices"
}

# the cell alone beside a paced bulk flow with no Shoal in it, from the node's host to europa, in the
# arm's middle window (item 391): two connections paced together to `rate` bytes a second, as a scan's
# two are at a share of the link, so the cell's rise beside a scan is told from any bulk flow's
bulk_arm() {
    ba_label=$1; ba_rate=$2; ba_cpu=${3:-$SAMPLER_CPU}
    ARM_INDEX=$((ARM_INDEX + 1))
    ba_at=$(($(date +%s) + 15)); ba_mid=$((ba_at + WARMUP + BEFORE))
    echo "== $(date -u +%FT%TZ) $ba_label: the cell alone beside $ba_rate bytes a second from $NODE_HOST's cpu $ba_cpu to europa"
    scp -q "$REPO/shoal-spike-scan/results/item-391-bulk.py" "$NODE_HOST:/tmp/item-391-bulk.py" || die "the bulk sender did not copy"
    taskset -c 1 python3 -I "$REPO/shoal-spike-scan/results/item-391-bulk.py" sink "$BULK_PORT" $((WARMUP + BEFORE + DURING + 60)) \
        > "$CAPS/$ba_label-sink.log" 2>&1 &
    ba_sink=$!
    on "$NODE_HOST" "taskset -c $ba_cpu python3 -I /tmp/item-391-bulk.py send $DRIVER_ADDR $BULK_PORT $ba_rate $ba_mid $DURING; rm -f /tmp/item-391-bulk.py" \
        > "$CAPS/$ba_label-send.log" 2>&1 &
    ba_send=$!
    driver run --way cell --resident --label "$ba_label" --out "$CAPS/$ba_label.json" --arm-index "$ARM_INDEX" \
        --cell-rows "$CELL_ROWS" --tagged-rows "$TAGGED_ROWS" --depth "$DEPTH" \
        --warmup "$WARMUP" --before "$BEFORE" --during "$DURING" --after "$AFTER" --start-at "$ba_at" \
        || echo "!! $ba_label failed: its capture, if any, is kept"
    wait "$ba_send" || echo "!! $ba_label's sender failed"
    kill "$ba_sink" 2>/dev/null; wait "$ba_sink" 2>/dev/null
    cat "$CAPS/$ba_label-send.log" "$CAPS/$ba_label-sink.log"
}

# a round of the share's sweep: each share's node made fresh and loaded, and the cell beside a scan
# of its resident rows; and the cell alone on a node made fresh and loaded, the round's control
round_pace() {
    rd=$1
    echo "== $(date -u +%FT%TZ) round $rd, the pace sweep"
    samplers_start "$rd"
    if [ -n "$AB_ORDER" ]; then
        # every item on each side in the round's order, then the control once, on the first side (O188)
        for rp_round_side in $(round_sides "$rd"); do
            side_use "$rp_round_side"
            pace_items "$rd" "$SHARES" "$rp_round_side"
        done
        side_use "${AB_ORDER%% *}"
        pace_items "$rd" "ctl=ctl" ""
    else
        pace_items "$rd" "$SHARES ctl=ctl" ""
    fi
    samplers_stop
    round_figures "$rd"
}

# a round's items of the pace sweep, their order reversed by round, each arm's tag carrying a side's letter if one
# is named (O188)
pace_items() {
    rd=$1; rp_items=$2; rp_side=$3
    # the order reversed by round, so no share always follows another
    if [ $((rd % 2)) -eq 0 ]; then rp_items=$(printf '%s\n' $rp_items | sed '1!G;h;$!d' | tr '\n' ' '); fi
    for rp_item in $rp_items; do
        rp_tag=${rp_item%%=*}; rp_value=${rp_item#*=}
        # its label's tag, with its side's letter for a run of sides (O188)
        rp_lab=$rp_tag$rp_side
        case $rp_tag in
            ctl)
                # every scan setting its default, and no scan
                SCANS=""
                fresh_node "r$rd-pace-ctl"
                arm "r$rd-pace-ctl" cell resident ;;
            other*)
                # another client's cell beside a scan at the share, its middle window as long as a
                # scan of the rows at that share takes
                SCANS="link_share: $rp_value"
                fresh_node "r$rd-pace-$rp_lab"
                OTHER_DURING=$(share_secs "$rp_value")
                other_arm "r$rd-pace-$rp_lab" "r$rd-pace-${rp_tag}scan" ;;
            projected|filtered)
                # every row read and encoded, almost nothing on the wire, scanned again and again
                # for as long as a scan in rows takes at the share, so the cell has its seconds
                SCANS="link_share: $rp_value"
                fresh_node "r$rd-pace-$rp_lab"
                arm "r$rd-pace-$rp_lab" "$rp_tag" resident "repeat=$(share_secs "$rp_value")" ;;
            *)
                # a share, then any of what item 391's diagnostic moves an arm by
                rp_share=${rp_value%%,*}
                RESOURCES_EXTRA=""; PURGE_DELAY=100; NODE_ENV_EXTRA=""; rp_flags=""; rp_qdisc=""; rp_bulk=""; rp_sendcpu=""
                rp_trace=""; rp_slice=""; rp_nodeslice=""; NETWORKING_EXTRA=""; rp_quickack=""; rp_alloc=""; rp_steps=""; rp_frees=""; rp_perf=""
                for rp_opt in $(printf '%s' "${rp_value#"$rp_share"}" | tr ',' ' '); do
                    case $rp_opt in
                        purge=*) PURGE_DELAY=${rp_opt#purge=} ;;
                        iowq=*) RESOURCES_EXTRA="io_worker_cpus: ${rp_opt#iowq=}" ;;
                        rto=*) NETWORKING_EXTRA="rto_min: ${rp_opt#rto=}" ;;
                        quickack=1) rp_quickack=1 ;;
                        page=*) rp_flags="$rp_flags $rp_opt" ;;
                        qdisc=*) rp_qdisc=${rp_opt#qdisc=} ;;
                        bulk=*) rp_bulk=${rp_opt#bulk=} ;;
                        sendcpu=*) rp_sendcpu=${rp_opt#sendcpu=} ;;
                        nodeenv=*) NODE_ENV_EXTRA=${rp_opt#nodeenv=} ;;
                        trace=1) rp_trace=1 ;;
                        alloctrace=1) rp_alloc=1 ;;
                        stepstrace=1) rp_steps=1 ;;
                        freestrace=1) rp_frees=1 ;;
                        perf=1) rp_perf=1 ;;
                        slice=*) rp_slice=${rp_opt#slice=} ;;
                        nodeslice=*) rp_nodeslice=${rp_opt#nodeslice=} ;;
                        *) die "an item of SHARES names $rp_opt, which no arm moves" ;;
                    esac
                done
                # one trace an arm: both write the trace's pid and stop each other's script
                [ "$(printf '%s' "$rp_trace$rp_alloc$rp_steps$rp_frees" | wc -c)" -le 1 ] \
                    || die "$rp_tag names more than one of trace=1, alloctrace=1, stepstrace=1 and freestrace=1, which never run in one arm"
                [ -n "$rp_qdisc" ] && qdisc_set "$rp_qdisc"
                [ -n "$rp_slice" ] && slice_set "$rp_slice"
                # before the node's load, so every connection the driver opens takes the route
                [ -n "$rp_quickack" ] && quickack_set on
                # a share of `cell` is the cell alone, a control under what the item moves
                if [ "$rp_share" = cell ] && [ -n "$rp_bulk" ]; then
                    SCANS=""
                    fresh_node "r$rd-pace-$rp_lab"
                    bulk_arm "r$rd-pace-$rp_lab" "$rp_bulk" "$rp_sendcpu"
                elif [ "$rp_share" = cell ]; then
                    SCANS=""
                    fresh_node "r$rd-pace-$rp_lab"
                    [ -n "$rp_nodeslice" ] && node_slice "r$rd-pace-$rp_lab" "$rp_nodeslice"
                    [ -n "$rp_trace" ] && trace_start "r$rd-pace-$rp_lab"
                    [ -n "$rp_alloc" ] && trace_start "r$rd-pace-$rp_lab" o180-alloc.bt alloc
                    [ -n "$rp_steps" ] && trace_start "r$rd-pace-$rp_lab" o180-steps.bt steps
                    [ -n "$rp_frees" ] && trace_start "r$rd-pace-$rp_lab" o230-frees.bt frees
                    [ -n "$rp_perf" ] && perf_start "r$rd-pace-$rp_lab"
                    arm "r$rd-pace-$rp_lab" cell resident
                    [ -n "$rp_perf" ] && perf_stop
                    { [ -n "$rp_trace" ] || [ -n "$rp_alloc" ] || [ -n "$rp_steps" ] || [ -n "$rp_frees" ]; } && trace_stop
                else
                    SCANS="link_share: $rp_share"
                    fresh_node "r$rd-pace-$rp_lab"
                    [ -n "$rp_nodeslice" ] && node_slice "r$rd-pace-$rp_lab" "$rp_nodeslice"
                    [ -n "$rp_trace" ] && trace_start "r$rd-pace-$rp_lab"
                    [ -n "$rp_alloc" ] && trace_start "r$rd-pace-$rp_lab" o180-alloc.bt alloc
                    [ -n "$rp_steps" ] && trace_start "r$rd-pace-$rp_lab" o180-steps.bt steps
                    [ -n "$rp_frees" ] && trace_start "r$rd-pace-$rp_lab" o230-frees.bt frees
                    [ -n "$rp_perf" ] && perf_start "r$rd-pace-$rp_lab"
                    # shellcheck disable=SC2086
                    arm "r$rd-pace-$rp_lab" rows resident $rp_flags
                    [ -n "$rp_perf" ] && perf_stop
                    { [ -n "$rp_trace" ] || [ -n "$rp_alloc" ] || [ -n "$rp_steps" ] || [ -n "$rp_frees" ]; } && trace_stop
                fi
                [ -n "$rp_qdisc" ] && qdisc_set default
                [ -n "$rp_slice" ] && slice_set default
                [ -n "$rp_quickack" ] && quickack_set default
                RESOURCES_EXTRA=""; PURGE_DELAY=100; NODE_ENV_EXTRA=""; NETWORKING_EXTRA="" ;;
        esac
    done
}

# the seconds a round's resident scan alone took, rounded up, or none before one ran
alone_secs() {
    as_file="$CAPS/r$1-res-alone.json"
    [ -s "$as_file" ] || return 0
    python3 -I -c 'import json, sys; print(-(-json.load(open(sys.argv[1]))["scan"]["millis"] // 1000))' "$as_file" 2>/dev/null
}

# the seconds a scan of the tagged rows takes at a share of titan's gigabit, rounded up: a row is
# about 1,085 bytes on the wire (M24's exit)
share_secs() {
    python3 -I -c 'import sys, math; pct = float(sys.argv[2].rstrip("%")); print(math.ceil(int(sys.argv[1]) * 1085 / (pct / 100 * 125e6)))' \
        "$TAGGED_ROWS" "$1"
}

# another client's cell, driven from its own host, beside a scan of the resident rows from europa:
# both started by the wall's clock, the cell's middle window OTHER_DURING seconds, as long as the
# scan is expected to take; its two captures' labels
other_arm() {
    oa_cell=$1; oa_scan=$2
    ARM_INDEX=$((ARM_INDEX + 1)); oa_index=$ARM_INDEX
    ARM_INDEX=$((ARM_INDEX + 1))
    oa_at=$(($(date +%s) + 20))
    echo "== $(date -u +%FT%TZ) $oa_cell from $OTHER_HOST over ${OTHER_DURING}s, beside $oa_scan from europa"
    on "$OTHER_HOST" "taskset -c $OTHER_CPUS $OTHER_STAGE/m24-exit run --addr $NODE_ADDR:$PORT --user exit \
        --password-file $OTHER_STAGE/exit.pw --way cell --resident --label $oa_cell --out $OTHER_STAGE/$oa_cell.json \
        --arm-index $oa_index --cell-rows $CELL_ROWS --tagged-rows $TAGGED_ROWS --depth $DEPTH --warmup $WARMUP \
        --before $BEFORE --during $OTHER_DURING --after $AFTER --start-at $oa_at" > "$CAPS/$oa_cell.log" 2>&1 &
    oa_pid=$!
    driver run --way rows --alone --resident --label "$oa_scan" --out "$CAPS/$oa_scan.json" --arm-index "$ARM_INDEX" \
        --cell-rows "$CELL_ROWS" --tagged-rows "$TAGGED_ROWS" --depth "$DEPTH" \
        --warmup "$WARMUP" --before "$BEFORE" --during "$DURING" --after "$AFTER" \
        --start-at $((oa_at + WARMUP + BEFORE)) || echo "!! $oa_scan failed: its capture, if any, is kept"
    wait "$oa_pid" || echo "!! $oa_cell failed on $OTHER_HOST"
    cat "$CAPS/$oa_cell.log"
    scp -q "$OTHER_HOST:$OTHER_STAGE/$oa_cell.json" "$CAPS/$oa_cell.json" || echo "!! $oa_cell's capture did not copy"
    on "$OTHER_HOST" "rm -f $OTHER_STAGE/$oa_cell.json"
}

# a round of the confirmation: the exit's resident arms again at the node's default share, the
# control beside them, a resident scan alone, and another client's cell; the archived control and
# an archived scan in the rounds up to EXTRA_ROUNDS; and the scan's twin, the cell alone beside a
# paced bulk flow at the scan's rate (item 391)
round_confirm() {
    rd=$1
    echo "== $(date -u +%FT%TZ) round $rd, the confirmation"
    SCANS=${CONFIRM_SCANS:-}
    samplers_start "$rd"
    fresh_node "r$rd-fresh"
    # the load's capture where the report looks for a round's
    cp "$CAPS/r$rd-fresh-load.json" "$CAPS/r$rd-load.json"
    if [ $((rd % 2)) -eq 1 ]; then rc_res="alone rows partitions ctl other bulk"; else rc_res="bulk other ctl partitions rows alone"; fi
    for rc_way in $rc_res; do
        case $rc_way in
            alone)
                arm "r$rd-res-alone" rows alone resident
                rc_secs=$(alone_secs "$rd"); [ -n "$rc_secs" ] && OTHER_DURING=$rc_secs ;;
            ctl) arm "r$rd-res-ctl" cell resident ;;
            other) other_arm "r$rd-res-other" "r$rd-res-otherscan" ;;
            bulk) bulk_arm "r$rd-res-bulk" "$CONFIRM_BULK" ;;
            *) arm "r$rd-res-$rc_way" "$rc_way" resident ;;
        esac
    done
    if [ "$rd" -le "$EXTRA_ROUNDS" ]; then
        if [ $((rd % 2)) -eq 1 ]; then rc_arc="cell rows"; else rc_arc="rows cell"; fi
        for rc_way in $rc_arc; do
            restarted "r$rd-arc-$rc_way"
            arm "r$rd-arc-$rc_way" "$rc_way"
        done
    fi
    samplers_stop
    round_figures "$rd"
}

cmd_run() {
    mkdir -p "$CAPS" "$OUT"
    build_ok
    # what was run, beside its captures
    {
        echo "commit $(git -C "$BUILD" rev-parse HEAD)"
        sha256sum "$BIN/m24-node" "$BIN/m24-exit"
        # and each side's, its worktree's commit and programs (O188)
        for rr_side in $AB_ORDER; do
            rr_build=$(side_build "$rr_side")
            echo "side $rr_side commit $(git -C "$rr_build" rev-parse HEAD)"
            sha256sum "$rr_build/target/deploy/release/m24-node" "$rr_build/target/deploy/release/m24-exit"
        done
        echo "node $NODE_HOST $NODE_ADDR:$PORT cores $CORES node_memory $NODE_MEMORY root $ROOT scans '${SCANS:-defaults}'"
        # the allocator's setting every node ran at, and the flags each build was made with (O230)
        echo "allocator ${ALLOC:-mimalloc's own}, purge delay an arm's own (100 unless it names one) $(alloc_env)"
        echo "build flags $(cat "$BUILD/target/deploy/m24-flags" 2>/dev/null || echo unknown)"
        for rr_side in $AB_ORDER; do
            echo "side $rr_side build flags $(cat "$(side_build "$rr_side")/target/deploy/m24-flags" 2>/dev/null || echo unknown)"
        done
        if [ -n "${PACE_ONLY:-}" ]; then
            echo "mode the pace sweep, shares $SHARES${OTHER_HOST:+, other client $OTHER_HOST cpus $OTHER_CPUS}"
        elif [ -n "${STREAMS_ONLY:-}" ]; then
            echo "mode X39's pre-check, a scan alone at one and two streams a shard"
        elif [ -n "${AHEAD_ONLY:-}" ]; then
            echo "mode X39's A/B, the next cursor sent ahead off and on"
        elif [ -n "${ONE_STREAM_ONLY:-}" ]; then
            echo "mode O182's A/B, a scan and the cell beside it at one and two streams a shard"
        elif [ -n "${CONFIRM:-}" ]; then
            echo "mode the confirmation, scans '${CONFIRM_SCANS:-defaults}', other client $OTHER_HOST cpus $OTHER_CPUS, twin $CONFIRM_BULK bytes a second"
        else
            echo "mode the exit"
        fi
        echo "rows cell $CELL_ROWS tagged $TAGGED_ROWS depth $DEPTH windows $WARMUP/$BEFORE/$DURING/$AFTER settle $SETTLE"
        echo "driver europa cpus $DRIVER_CPUS; sampler cpu $SAMPLER_CPU on $NODE_HOST"
        on "$NODE_HOST" "uname -r; lscpu | grep 'Model name'"
        uname -r; lscpu | grep 'Model name'
    } > "$CAPS/run.txt"
    trap 'samplers_stop; trace_stop; perf_stop; other_gone; node_gone; qdisc_set default; slice_set default; quickack_set default; restore' EXIT
    trap 'exit 143' INT TERM
    hold
    node_stage
    other_stage
    # the other client's middle window until a round's scan alone says how long a scan takes
    OTHER_DURING=$DURING
    # a principal with `read` alone is refused a scan by name before any round
    node_wipe
    node_up refused
    driver load --cell-rows 100 --tagged-rows 100 > /dev/null || die "the first load failed"
    taskset -c "$DRIVER_CPUS" "$BIN/m24-exit" refused --addr "$NODE_ADDR:$PORT" --user reader \
        --password-file "$LAB/run/reader.pw" > "$CAPS/refused.json" || die "a principal without scan was not refused"
    cat "$CAPS/refused.json"
    rn=$ROUND_FROM
    while [ "$rn" -lt $((ROUND_FROM + ROUNDS)) ]; do
        if [ -n "${PACE_ONLY:-}" ]; then
            round_pace "$rn"
        elif [ -n "${STREAMS_ONLY:-}" ]; then
            round_streams "$rn"
        elif [ -n "${AHEAD_ONLY:-}" ]; then
            round_ahead "$rn"
        elif [ -n "${ONE_STREAM_ONLY:-}" ]; then
            round_one_stream "$rn"
        elif [ -n "${CONFIRM:-}" ]; then
            round_confirm "$rn"
        else
            round "$rn"
        fi
        rn=$((rn + 1))
    done
    echo "== $(date -u +%FT%TZ) every round done"
}

cmd_start() {
    cmd_check
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/m24-exit-lab.sh"
    cp "$SAMPLER" "$LAB/run/m24-exit-sample.sh"
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306)
    sudo systemd-run --unit=m24-exit-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=BUILD="$BUILD" --setenv=ROUNDS="$ROUNDS" \
        --setenv=ROUND_FROM="$ROUND_FROM" --setenv=EXTRA_ROUNDS="$EXTRA_ROUNDS" --setenv=QUICK="${QUICK:-}" --setenv=SCANS="$SCANS" \
        --setenv=CELL_ROWS="$CELL_ROWS" --setenv=TAGGED_ROWS="$TAGGED_ROWS" --setenv=DEPTH="$DEPTH" \
        --setenv=WARMUP="$WARMUP" --setenv=BEFORE="$BEFORE" --setenv=DURING="$DURING" --setenv=AFTER="$AFTER" \
        --setenv=SETTLE="$SETTLE" --setenv=NODE_MEMORY="$NODE_MEMORY" --setenv=CORES="$CORES" \
        --setenv=ROOT="$ROOT" --setenv=PORT="$PORT" --setenv=DRIVER_CPUS="$DRIVER_CPUS" --setenv=SAMPLER_CPU="$SAMPLER_CPU" \
        --setenv=PACE_ONLY="${PACE_ONLY:-}" --setenv=SHARES="$SHARES" --setenv=CONFIRM="${CONFIRM:-}" \
        --setenv=AB_ORDER="$AB_ORDER" --setenv=AB_A="$AB_A" --setenv=AB_B="$AB_B" --setenv=AB_C="$AB_C" \
        --setenv=STREAMS_ONLY="${STREAMS_ONLY:-}" --setenv=AHEAD_ONLY="${AHEAD_ONLY:-}" --setenv=ONE_STREAM_ONLY="${ONE_STREAM_ONLY:-}" \
        --setenv=CONFIRM_SCANS="${CONFIRM_SCANS:-}" --setenv=CONFIRM_BULK="$CONFIRM_BULK" --setenv=OTHER_HOST="$OTHER_HOST" --setenv=OTHER_CPUS="$OTHER_CPUS" \
        --setenv=NODE_HOST="$NODE_HOST" --setenv=STAGES="$STAGES" --setenv=STAGE_SAMPLE="$STAGE_SAMPLE" \
        --setenv=STAGE_FLUSH_AT="$STAGE_FLUSH_AT" --setenv=ALLOC="${ALLOC:-}" \
        sh -c "exec sh $LAB/run/m24-exit-lab.sh run >> $LAB/run/m24-exit.log 2>&1"
    echo "started m24-exit-lab; tail -f $LAB/run/m24-exit.log"
}

cmd_stop() {
    st_main=$(systemctl show m24-exit-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "m24-exit-lab is not running"
    # the script, then the driver under it, so its trap puts the hosts back once the driver exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        kill -INT "$st_child" 2>/dev/null
    done
    st_tries=0
    while [ "$(systemctl show m24-exit-lab -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "m24-exit-lab is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/m24-exit.log"
}

cmd_status() {
    systemctl show m24-exit-lab -p ActiveState --value
    grep -E '^(==|!!) ' "$LAB/run/m24-exit.log" 2>/dev/null | tail -n 6
}

# the captures as they are, each arm's samples and figures cut to its own seconds by the report,
# and the report itself, into the results
cmd_fetch() {
    mkdir -p "$OUT/captures"
    cp "$CAPS"/r*-*.json "$CAPS/refused.json" "$CAPS/run.txt" "$OUT/captures/" || die "no captures under $CAPS"
    python3 -I "$REPORT" "$CAPS" --slim "$OUT/arms.json" > "$OUT/report.md" || die "the report failed"
    echo "fetched $(ls "$OUT/captures" | wc -l) files into $OUT; the report is $OUT/report.md"
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    build) cmd_build ;;
    check) cmd_check ;;
    run) cmd_run ;;
    start) cmd_start ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    verify) cmd_verify ;;
    *) die "snapshot, build, check, start, status, stop, fetch or verify" ;;
esac
