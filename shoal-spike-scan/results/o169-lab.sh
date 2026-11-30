#!/bin/sh
# O169 on europa: what a paced walk's archive reads fault, by where their buffers are freed
# (docs/src/appendix/optimizations.md, O169). Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/o169-lab.sh snapshot    # europa's state, before anything
#   sh shoal-spike-scan/results/o169-lab.sh build       # the measurement's binary, from the commit checked out
#   sh shoal-spike-scan/results/o169-lab.sh check       # built, and the tree clean
#   QUICK=1 sh shoal-spike-scan/results/o169-lab.sh start   # one round of both sides at a tenth, and a traced one
#   sh shoal-spike-scan/results/o169-lab.sh start       # four rounds of both sides, then a traced round of each
#   RUN=control sh shoal-spike-scan/results/o169-lab.sh start   # X19's E4 from F134's own binaries, ABBA
#   RUN=control-traced sh shoal-spike-scan/results/o169-lab.sh start   # once each, every fault traced a second
#   RUN=placed sh shoal-spike-scan/results/o169-lab.sh start    # today's build, its shards on X19's cores
#   sh shoal-spike-scan/results/o169-lab.sh status | stop | verify
#
# Each run is one process of shoal/tests/read_faults.rs's `what_a_paced_walks_reads_fault`: E4's million
# archived kibibyte partitions in sixteen hot tablets on the Optane, read four ways by nodes of four shards on
# cores 8 to 11 (and one shard on core 8), the test's own threads on cpus 4-7 and 20-23, each at the product's pace
# and with its ceiling lifted so the device's share of busy time holds it, as it held X19's E4. The rows are written
# one hot tablet after another as E4's were, so a page's reads are long runs; LOAD=together writes every tablet at
# once, a tablet's partitions then in short runs over every archive. Side A runs mimalloc
# at its default purge delay, side B at a deployed node's 100 ms (MIMALLOC_PURGE_DELAY). Rounds run A B, B A,
# A B, B A; a traced round of each side follows, `sudo -n bpftrace` counting every fault, whose timings are
# not used.
#
# The tmdb node, the maintenance timers and the governor are held for a run and put back on every way out;
# every change is recorded in o169-host-changes.txt, which `verify` checks against the snapshot. reef.service
# is never stopped, held or named, and no cpu of core 15 runs anything of this run. Never edit this file
# while a run's unit runs: `start` runs a copy of it. Never touch /optane beyond /optane/o169, which a run
# makes and removes.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/o169}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o169}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
BIN=$LAB/bin/read_faults
SNAP=$LAB/snap
CHANGES=$OUT/o169-host-changes.txt
ROUNDS=${ROUNDS:-4}
ROUND_FROM=${ROUND_FROM:-1}
DIR=/optane/o169
# the shards on cores 8 to 11, every other core kept off; the test's own threads apart from them and from
# core 15, which reef's node holds
EXCLUDE_CORES=0,1,2,3,4,5,6,7,12,13,14,15
CLIENT_CPUS=4-7,20-23
MIB=1024
# how the rows are written: `tablets`, one hot tablet after another as E4 did, or `together`
LOAD=${LOAD:-tablets}
[ -n "${QUICK:-}" ] && { ROUNDS=1; MIB=102; }

die() {
    echo "o169-lab: $*" >&2
    exit 1
}

# append a line to the record of what was changed on the host
changed() {
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

# ---------------------------------------------------------------------------------------------
# europa's state, before and after

snapshot_host() {
    sn_dir="$SNAP/europa-$1"
    mkdir -p "$sn_dir"
    systemctl list-unit-files --state=enabled --no-legend --plain | awk '{print $1}' | sort > "$sn_dir/units-enabled.txt"
    systemctl list-units --all --plain --no-legend 'shoal-*' 'reef*' | awk '{print $1, $3}' | sort > "$sn_dir/units-shoal.txt"
    { ls -d /optane/o169* 2>/dev/null; ls /etc/sysctl.d | sort; } > "$sn_dir/paths.txt"
    { cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb reef; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; } > "$sn_dir/state.txt"
}

cmd_snapshot() {
    snapshot_host before
    echo "snapshot europa -> $SNAP/europa-before"
}

cmd_verify() {
    snapshot_host after
    if diff -r "$SNAP/europa-before" "$SNAP/europa-after" > "$SNAP/europa.diff"; then
        echo "europa: identical to its snapshot"
    else
        echo "europa: differs from its snapshot:"; cat "$SNAP/europa.diff"; return 1
    fi
}

# ---------------------------------------------------------------------------------------------
# europa held for a run, and put back

hold() {
    [ -s "$LAB/governor" ] || cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor > "$LAB/governor"
    sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer
    while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do
        sleep 10
    done
    sudo cpupower frequency-set -g performance > /dev/null
    changed "europa: shoal-tmdb, e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped; governor performance (was $(cat "$LAB/governor"))"
}

restore() {
    if [ -s "$LAB/governor" ]; then
        rs_was=$(cat "$LAB/governor")
        sudo cpupower frequency-set -g "$rs_was" > /dev/null
    else
        rs_was="left as it is, since no hold recorded one"
    fi
    sudo systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer shoal-tmdb
    changed "europa: governor $rs_was; e2scrub_all.timer, fstrim.timer, apt-daily.timer, apt-daily-upgrade.timer and shoal-tmdb started"
    rm -f "$LAB/governor"
}

# the Optane has room for a run's two tables, and the root is not near full
roots_ok() {
    ro_used=$(df --output=pcent /optane | tail -n 1 | tr -dc '0-9')
    [ "${ro_used:-100}" -lt 85 ] || die "/optane is ${ro_used}% full"
    ro_used=$(df --output=pcent / | tail -n 1 | tr -dc '0-9')
    [ "${ro_used:-100}" -lt 96 ] || die "/ is ${ro_used}% full"
}

# ---------------------------------------------------------------------------------------------
# the measurement's build

cmd_build() {
    # from a commit, never a tree with changes, so the binary is that commit's
    [ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || die "the tree has uncommitted changes"
    bd_exe=$(cargo test --release -p shoal --test read_faults --no-run --message-format=json 2>/dev/null \
        | python3 -I -c 'import json,sys
for line in sys.stdin:
    try: m = json.loads(line)
    except ValueError: continue
    if m.get("reason") == "compiler-artifact" and m.get("target", {}).get("name") == "read_faults" and m.get("executable"):
        print(m["executable"])' | tail -n 1)
    [ -x "$bd_exe" ] || die "the measurement did not build"
    mkdir -p "$LAB/bin"
    cp "$bd_exe" "$BIN"
    { echo "commit $(git -C "$REPO" rev-parse HEAD)"; echo "sha256 $(sha256sum "$BIN" | cut -d' ' -f1)"; \
        echo "built $(date -u +%FT%TZ)"; } > "$LAB/bin/build.txt"
    cat "$LAB/bin/build.txt"
}

cmd_check() {
    [ -x "$BIN" ] || die "build the measurement first: o169-lab.sh build"
    # the binary's commit, or one since that changed nothing but the lab's scripts and records, which it does not
    # build from: its build.txt still names the commit it was built at
    ck_built=$(sed -n 's/^commit //p' "$LAB/bin/build.txt")
    [ -n "$ck_built" ] || die "the binary's build.txt names no commit: build again"
    git -C "$REPO" diff --quiet "$ck_built" HEAD -- . ':(exclude)shoal-spike-scan/results' \
        || die "the binary is not this commit's: build again"
    cat "$LAB/bin/build.txt"
}

# ---------------------------------------------------------------------------------------------
# the rounds

# one process of the measurement: a side, a round, traced or not, its lines and log in a directory of its own
run_side() {
    rs_side=$1; rs_round=$2; rs_traced=$3
    rs_tag=r$rs_round-$rs_side
    [ -n "$rs_traced" ] && rs_tag=$rs_tag-traced
    rs_dir=$OUT/runs/$rs_tag
    [ -e "$rs_dir/lines.jsonl" ] && die "$rs_dir has lines already: move them aside first"
    mkdir -p "$rs_dir"
    roots_ok
    case $rs_side in
        A) rs_purge="" ;;
        B) rs_purge=100 ;;
    esac
    echo "== $(date -u +%FT%TZ) $rs_tag (purge delay ${rs_purge:-mimalloc's default})"
    env -u MIMALLOC_PURGE_DELAY ${rs_purge:+MIMALLOC_PURGE_DELAY=$rs_purge} \
        SHOAL_READ_FAULTS_DIR="$DIR" SHOAL_READ_FAULTS_DEVICE="$DEVICE" SHOAL_READ_FAULTS_MIB="$MIB" \
        SHOAL_READ_FAULTS_ROUND="$rs_round" SHOAL_READ_FAULTS_SIDE="$rs_side" SHOAL_READ_FAULTS_EXCLUDE_CORES="$EXCLUDE_CORES" \
        SHOAL_READ_FAULTS_OUT="$rs_dir/lines.jsonl" SHOAL_READ_FAULTS_LOAD="$LOAD" ${rs_traced:+SHOAL_READ_FAULTS_TRACE=1} \
        taskset -c "$CLIENT_CPUS" "$BIN" --ignored --nocapture --exact what_a_paced_walks_reads_fault > "$rs_dir/run.log" 2>&1 \
        || die "$rs_tag failed: $rs_dir/run.log"
    grep '^|' "$rs_dir/run.log"
    rm -rf "${DIR:?}"/.tmp*
}

cmd_run() {
    cmd_check
    # the device /optane is on, whose reads each arm counts
    DEVICE=$(lsblk -no PKNAME "$(findmnt -no SOURCE /optane)")
    [ -n "$DEVICE" ] || die "no device found under /optane"
    mkdir -p "$OUT/runs" "$(dirname "$CHANGES")"
    cp "$LAB/bin/build.txt" "$OUT/build.txt"
    sudo mkdir -p "$DIR" && sudo chown "$(id -un):$(id -gn)" "$DIR"
    changed "europa: $DIR made"
    hold
    trap 'sudo rm -rf "$DIR"; changed "europa: $DIR removed"; restore' EXIT
    trap 'exit 143' INT TERM
    rn_round=$ROUND_FROM
    while [ "$rn_round" -lt $((ROUND_FROM + ROUNDS)) ]; do
        # A B in an odd round, B A in an even one
        if [ $((rn_round % 2)) -eq 1 ]; then rn_order="A B"; else rn_order="B A"; fi
        for rn_side in $rn_order; do
            run_side "$rn_side" "$rn_round" ""
        done
        rn_round=$((rn_round + 1))
    done
    # a traced round of each side, apart from the timed ones
    for rn_side in A B; do
        run_side "$rn_side" "$rn_round" traced
    done
    echo "== $(date -u +%FT%TZ) every round done"
}

# X19's E4 on today's europa, from the binaries F134's run built (target/lab/o162-before and -after,
# bb09726f and 6ea6f770 with X19's spike commits): its filter leg, a tablet at a time, the product's walk
# handing every partition out beside pages that drop theirs, so the host's part in what F134 found is told
# from the code's. Each in a directory of X19's (its driver refuses any other), removed after it
cmd_control() {
    ct_before=$REPO/target/lab/o162-before/target/release/x19
    ct_after=$REPO/target/lab/o162-after/target/release/x19
    [ -x "$ct_before" ] && [ -x "$ct_after" ] || die "X19's F134 binaries are not under target/lab/o162-*"
    DEVICE=$(lsblk -no PKNAME "$(findmnt -no SOURCE /optane)")
    mkdir -p "$OUT/x19-control" "$(dirname "$CHANGES")"
    { echo "before $(sha256sum "$ct_before" | cut -d' ' -f1) bb09726f"; echo "after $(sha256sum "$ct_after" | cut -d' ' -f1) 6ea6f770"; } \
        > "$OUT/x19-control/build.txt"
    sudo mkdir -p /optane/x19 && sudo chown "$(id -un):$(id -gn)" /optane/x19
    changed "europa: /optane/x19 made"
    hold
    trap 'sudo rm -rf /optane/x19; changed "europa: /optane/x19 removed"; restore' EXIT
    trap 'exit 143' INT TERM
    ct_round=1
    for ct_side in after before before after; do
        ct_out=$OUT/x19-control/x19-filter-r$ct_round-$ct_side.jsonl
        [ -e "$ct_out" ] && die "$ct_out is there already"
        roots_ok
        echo "== $(date -u +%FT%TZ) x19 filter $ct_side round $ct_round"
        eval "ct_bin=\$ct_$ct_side"
        # X19's shards where its conf puts them, its client threads off core 15, which reef's node holds
        taskset -c 1-14,17-30 "$ct_bin" filter --dir /optane/x19/filter --round "$ct_round" --device "$DEVICE" --client-cpus 12,13,14 > "$ct_out" \
            || die "x19 filter $ct_side round $ct_round failed"
        rm -rf /optane/x19/filter
        ct_round=$((ct_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every control round done"
}

# the same, F134's binary and the one before it once each, every fault the process takes in handle_mm_fault
# counted by thread name and pin or touch each second by bpftrace, and each of X19's lines stamped with the
# second it came, so a second's faults are read against the arm it fell in (o169-report.py control)
CONTROL_TRACE='kprobe:handle_mm_fault /pid == $1/ { @start[tid] = nsecs; @pin[tid] = (arg3 == 0); }
kretprobe:handle_mm_fault /pid == $1 && @start[tid] > 0/ {
  @n[comm, @pin[tid]] = count(); @ns[comm, @pin[tid]] = sum(nsecs - @start[tid]);
  delete(@start[tid]); delete(@pin[tid]); }
interval:s:1 { time("t %s\n"); print(@n); print(@ns); clear(@n); clear(@ns); }
END { clear(@start); clear(@pin); clear(@n); clear(@ns); }'

cmd_control_traced() {
    ct_before=$REPO/target/lab/o162-before/target/release/x19
    ct_after=$REPO/target/lab/o162-after/target/release/x19
    [ -x "$ct_before" ] && [ -x "$ct_after" ] || die "X19's F134 binaries are not under target/lab/o162-*"
    DEVICE=$(lsblk -no PKNAME "$(findmnt -no SOURCE /optane)")
    mkdir -p "$OUT/x19-control/traced" "$(dirname "$CHANGES")"
    sudo mkdir -p /optane/x19 && sudo chown "$(id -un):$(id -gn)" /optane/x19
    changed "europa: /optane/x19 made"
    hold
    trap 'sudo pkill -INT -x bpftrace; sudo rm -rf /optane/x19; changed "europa: /optane/x19 removed"; restore' EXIT
    trap 'exit 143' INT TERM
    ct_round=5
    for ct_side in after before; do
        ct_out=$OUT/x19-control/traced/x19-filter-r$ct_round-$ct_side
        [ -e "$ct_out.jsonl" ] && die "$ct_out.jsonl is there already"
        roots_ok
        echo "== $(date -u +%FT%TZ) x19 filter $ct_side round $ct_round, traced"
        eval "ct_bin=\$ct_$ct_side"
        # X19's lines stamped as they come, its process traced from its start
        { taskset -c 1-14,17-30 "$ct_bin" filter --dir /optane/x19/filter --round "$ct_round" --device "$DEVICE" \
            --client-cpus 12,13,14 & echo $! > "$ct_out.pid"; wait $!; } | while IFS= read -r ct_line; do
            printf '%s %s\n' "$(date +%s)" "$ct_line"; done > "$ct_out.stamped" &
        ct_pipe=$!
        while [ ! -s "$ct_out.pid" ]; do sleep 0.1; done
        sudo -n bpftrace -q -e "$CONTROL_TRACE" "$(cat "$ct_out.pid")" > "$ct_out.faults" 2>/dev/null &
        wait "$ct_pipe" || die "x19 filter $ct_side round $ct_round failed"
        sudo pkill -INT -x bpftrace
        sleep 2
        # the lines alone, as the untraced control's are
        cut -d' ' -f2- "$ct_out.stamped" > "$ct_out.jsonl"
        rm -rf /optane/x19/filter "$ct_out.pid"
        ct_round=$((ct_round + 1))
    done
    echo "== $(date -u +%FT%TZ) every traced control round done"
}

# today's build with its shards where X19's sat (cores 1 to 4), every other core kept off: one round of the
# walk and kept-none at the product's pace, so a placement's part in the busy time a MiB is told from the code's
cmd_placed() {
    EXCLUDE_CORES=0,5,6,7,8,9,10,11,12,13,14,15
    CLIENT_CPUS=8-11,24-27
    OUT=$OUT/placed
    cmd_check
    DEVICE=$(lsblk -no PKNAME "$(findmnt -no SOURCE /optane)")
    mkdir -p "$OUT/runs" "$(dirname "$CHANGES")"
    cp "$LAB/bin/build.txt" "$OUT/build.txt"
    sudo mkdir -p "$DIR" && sudo chown "$(id -un):$(id -gn)" "$DIR"
    changed "europa: $DIR made"
    hold
    trap 'sudo rm -rf "$DIR"; changed "europa: $DIR removed"; restore' EXIT
    trap 'exit 143' INT TERM
    export SHOAL_READ_FAULTS_ARMS=walk,kept-none SHOAL_READ_FAULTS_PACES=product
    run_side A 1 ""
    run_side B 2 ""
    echo "== $(date -u +%FT%TZ) every placed round done"
}

# ---------------------------------------------------------------------------------------------
# a run in a unit of its own

cmd_start() {
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/o169-lab.sh"
    sudo systemd-run --unit=o169-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=ROUNDS="$ROUNDS" --setenv=ROUND_FROM="$ROUND_FROM" \
        --setenv=QUICK="${QUICK:-}" --setenv=LOAD="$LOAD" \
        sh -c "exec sh $LAB/run/o169-lab.sh ${RUN:-run} >> $LAB/run/o169-lab.log 2>&1"
    echo "started o169-lab; tail -f $LAB/run/o169-lab.log"
}

cmd_status() {
    systemctl status o169-lab --no-pager 2>/dev/null | head -n 5
    tail -n 12 "$LAB/run/o169-lab.log" 2>/dev/null
}

cmd_stop() {
    sp_main=$(systemctl show o169-lab -p MainPID --value)
    [ -n "$sp_main" ] && [ "$sp_main" != 0 ] || die "o169-lab is not running"
    # the script, then what it runs, so its trap puts the host back once they exit
    kill -TERM "$sp_main"
    for sp_child in $(pgrep -P "$sp_main"); do
        for sp_run in $sp_child $(pgrep -P "$sp_child"); do
            kill -INT "$sp_run" 2>/dev/null
        done
    done
    sp_tries=0
    while [ "$(systemctl show o169-lab -p ActiveState --value)" != inactive ]; do
        sp_tries=$((sp_tries + 1))
        [ "$sp_tries" -gt 120 ] && die "o169-lab did not stop in ten minutes"
        sleep 5
    done
    echo "o169-lab stopped"
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    build) cmd_build ;;
    check) cmd_check ;;
    start) cmd_start ;;
    run) cmd_run ;;
    control) cmd_control ;;
    control-traced) cmd_control_traced ;;
    placed) cmd_placed ;;
    status) cmd_status ;;
    stop) cmd_stop ;;
    verify) cmd_verify ;;
    *) die "snapshot | build | check | start | status | stop | verify" ;;
esac
