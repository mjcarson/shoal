#!/bin/sh
# O147's probe on a lab host (2026-11-10): five writers making their own buffered appends durable with
# `fdatasync`, as five shards' WALs do, synced each from a cpu of its own (2-6, as a shard's io_uring
# workers ran on its own cpu), all from cpus 0 and 1 (the control core, `io_worker_cpus: control`), or all
# from cpus 1 and 7 (`spare` on the m23 side cluster). The host's 970 EVO keeps a hardware queue a cpu, so
# the layouts sync through five queues or through two. ROUNDS rounds, the layouts' order rotating, each
# warmed past the drive's change of flush and measured, the whole NVMe's flushes counted around it, on the
# host's /xfs. Run from the repository root on europa:
#
#   sh shoal-spike/results/o147-lab.sh start     # copy the probe, run it in a unit on the host
#   sh shoal-spike/results/o147-lab.sh status    # the unit, and the runs done
#   sh shoal-spike/results/o147-lab.sh fetch     # the runs into shoal-spike-scan/results/o147/probe/
#   sh shoal-spike/results/o147-lab.sh report    # every layout's commits, flushes and times, by round
#
# The host's tmdb node is stopped and its governor set to performance for the run, and both are put back,
# and the probe's directory removed, on every way out, by the unit on the host itself, so a lost ssh session
# leaves nothing changed. Never run beside a side cluster or a bench on the host.
set -u
HOST=${HOST:-titan}
ROUNDS=${ROUNDS:-4}
WARM=${WARM:-100}
MEASURE=${MEASURE:-60}
BYTES=${BYTES:-8192}
REMOTE=/var/tmp/o147
DIR=/xfs/o147
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o147/probe}
UNIT=o147-probe
# the layouts, a name and each writer's cpus: one of its own, or a set the scheduler places it in
LAYOUTS="own:2,3,4,5,6 control:0+1,0+1,0+1,0+1,0+1 spare:1+7,1+7,1+7,1+7,1+7"

die() { echo "o147-lab: $*" >&2; exit 1; }
on() { ssh -o BatchMode=yes "$HOST" "$@"; }

# the host side: hold, run every round's layouts in its order, put back on every way out
host_script() {
    cat <<EOF
#!/bin/sh
set -u
governor=\$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
restore() {
    rm -rf $DIR
    sudo cpupower frequency-set -g "\$governor" > /dev/null
    sudo systemctl start shoal-tmdb
    echo "restored: $DIR removed, governor \$governor, shoal-tmdb \$(systemctl is-active shoal-tmdb)" >> $REMOTE/run.log
}
trap restore EXIT INT TERM
sudo systemctl stop shoal-tmdb
sudo cpupower frequency-set -g performance > /dev/null
mkdir -p $DIR
echo "held: governor \$governor -> performance, shoal-tmdb stopped, $DIR made" >> $REMOTE/run.log
round=1
while [ "\$round" -le $ROUNDS ]; do
    # the layouts rotated by round, so none is always the first after a rest
    order=\$(echo "$LAYOUTS" | tr ' ' '\n' | awk -v rot=\$(( (round - 1) % 3 )) '{ a[NR - 1] = \$0 } END { for (i = 0; i < NR; i++) print a[(i + rot) % NR] }')
    for layout in \$order; do
        name=\${layout%%:*}; cpus=\${layout#*:}
        echo "== \$(date -u +%FT%TZ) round \$round \$name" >> $REMOTE/run.log
        python3 -I $REMOTE/o151-flushprobe.py --dir $DIR --round "\$round" --warm $WARM --measure $MEASURE \\
            --bytes $BYTES --ways buffered --cpus "\$cpus" --out $REMOTE/round-\$round-\$name.json >> $REMOTE/run.log 2>&1 || exit 1
    done
    round=\$((round + 1))
done
echo "== \$(date -u +%FT%TZ) done" >> $REMOTE/run.log
EOF
}

case ${1:-} in
    start)
        on "systemctl is-active -q $UNIT" && die "$UNIT is running on $HOST"
        on "systemctl list-units --plain --no-legend 'shoal-*' | grep -v shoal-tmdb" | grep -q . && die "$HOST runs a side cluster"
        on "[ ! -e $DIR ]" || die "$HOST has $DIR already"
        on "rm -rf $REMOTE && mkdir -p $REMOTE" || die "no $REMOTE on $HOST"
        scp -q shoal-spike/results/o151-flushprobe.py "$HOST:$REMOTE/" || die "the probe was not copied"
        host_script | on "cat > $REMOTE/o147-host.sh" || die "the host script was not written"
        on "sudo systemd-run --unit=$UNIT --collect -p User=\$(id -un) -p Group=\$(id -gn) -p KillMode=mixed \
            -p TimeoutStopSec=120 sh $REMOTE/o147-host.sh" || die "the unit did not start"
        echo "started $UNIT on $HOST: about $((ROUNDS * 3 * (WARM + MEASURE + 5) / 60)) minutes"
        ;;
    status)
        on "systemctl is-active $UNIT; tail -n 5 $REMOTE/run.log; ls $REMOTE"
        ;;
    fetch)
        on "systemctl is-active -q $UNIT" && die "$UNIT is still running"
        mkdir -p "$OUT"
        scp -q "$HOST:$REMOTE/round-*.json" "$HOST:$REMOTE/run.log" "$OUT/" || die "the runs were not fetched"
        ls "$OUT"
        ;;
    report)
        python3 -I - "$OUT" <<'EOF'
import glob, json, os, re, statistics, sys
runs = []
for path in sorted(glob.glob(os.path.join(sys.argv[1], "round-*.json"))):
    name = re.fullmatch(r"round-(\d+)-(\w+)\.json", os.path.basename(path))
    figures = json.load(open(path))
    runs.append((int(name.group(1)), name.group(2), figures["cpus"], figures["ways"][0]))
if not runs:
    sys.exit("no runs")
first = json.load(open(sorted(glob.glob(os.path.join(sys.argv[1], "round-*.json")))[0]))
print(f"{first['host']}, {first['writers']} writers of {first['bytes']} bytes, buffered appends and their own fdatasync, "
      f"warmed {first['warm']:.0f} s and measured {first['measure']:.0f} s a run, write cache {first['write_cache']}\n")
print("| Round | Layout | Commits a second | Flushes a second | Flushes a commit | p50 ms | p99 ms |")
print("| --- | --- | --- | --- | --- | --- | --- |")
by_layout = {}
for round_, layout, cpus, way in sorted(runs):
    per_commit = way["flushes_per_sec"] / way["commits_per_sec"] if way["commits_per_sec"] else 0
    by_layout.setdefault(layout, []).append((way, per_commit))
    print(f"| {round_} | {layout} | {way['commits_per_sec']:.0f} | {way['flushes_per_sec']:.0f} | {per_commit:.2f} | "
          f"{way['p50_ms']:.2f} | {way['p99_ms']:.2f} |")
print("\n| Layout | Commits a second | Flushes a commit | p50 ms | p99 ms |")
print("| --- | --- | --- | --- | --- |")
span = lambda values: f"{statistics.median(values):.3g} [{min(values):.3g}, {max(values):.3g}]"
for layout, rows in by_layout.items():
    print(f"| {layout} | {span([way['commits_per_sec'] for way, _ in rows])} | {span([per for _, per in rows])} | "
          f"{span([way['p50_ms'] for way, _ in rows])} | {span([way['p99_ms'] for way, _ in rows])} |")
EOF
        ;;
    *) die "start | status | fetch | report" ;;
esac
