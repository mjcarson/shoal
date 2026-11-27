#!/bin/sh
# O151's probe on a lab host (2026-11-08): o151-flushprobe.py's three ways of making five writers' batches
# durable, ROUNDS rounds, the order rotating, on the host's 970 EVO under /xfs, the root a side cluster's
# WAL is on. Run from the repository root on europa:
#
#   sh shoal-spike/results/o151-lab.sh start     # copy the probe, run it in a unit on the host
#   sh shoal-spike/results/o151-lab.sh status    # the unit, and the rounds done
#   sh shoal-spike/results/o151-lab.sh fetch     # the rounds into shoal-spike/results/o151/
#   sh shoal-spike/results/o151-lab.sh report    # every way's commits and flushes a second, by round
#
# The host's tmdb node is stopped and its governor set to performance for the run, and both are put
# back, and the probe's directory removed, on every way out, by the unit on the host itself, so a lost
# ssh session leaves nothing changed. Never run beside a side cluster or a bench on the host.
set -u
HOST=${HOST:-titan}
ROUNDS=${ROUNDS:-4}
WARM=${WARM:-100}
MEASURE=${MEASURE:-60}
BYTES=${BYTES:-8192}
REMOTE=/var/tmp/o151
DIR=/xfs/o151
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike/results/o151}
UNIT=o151-probe

die() { echo "o151-lab: $*" >&2; exit 1; }
on() { ssh -o BatchMode=yes "$HOST" "$@"; }

# the host side: hold, run every round, put back on every way out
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
    echo "== \$(date -u +%FT%TZ) round \$round" >> $REMOTE/run.log
    python3 -I $REMOTE/o151-flushprobe.py --dir $DIR --round "\$round" --warm $WARM --measure $MEASURE \\
        --bytes $BYTES --out $REMOTE/round-\$round.json >> $REMOTE/run.log 2>&1 || exit 1
    round=\$((round + 1))
done
echo "== \$(date -u +%FT%TZ) done" >> $REMOTE/run.log
EOF
}

case ${1:-} in
    start)
        on "systemctl is-active -q $UNIT" && die "$UNIT is running on $HOST"
        on "systemctl list-units --plain --no-legend 'shoal-*' | grep -v shoal-tmdb" | grep -q . && die "$HOST runs a side cluster"
        on "rm -rf $REMOTE && mkdir -p $REMOTE" || die "no $REMOTE on $HOST"
        scp -q shoal-spike/results/o151-flushprobe.py "$HOST:$REMOTE/" || die "the probe was not copied"
        host_script | on "cat > $REMOTE/o151-host.sh" || die "the host script was not written"
        on "sudo systemd-run --unit=$UNIT --collect -p User=\$(id -un) -p Group=\$(id -gn) -p KillMode=mixed \
            -p TimeoutStopSec=120 sh $REMOTE/o151-host.sh" || die "the unit did not start"
        echo "started $UNIT on $HOST: about $((ROUNDS * 3 * (WARM + MEASURE + 5) / 60)) minutes"
        ;;
    status)
        on "systemctl is-active $UNIT; tail -n 5 $REMOTE/run.log; ls $REMOTE"
        ;;
    fetch)
        on "systemctl is-active -q $UNIT" && die "$UNIT is still running"
        mkdir -p "$OUT"
        scp -q "$HOST:$REMOTE/round-*.json" "$HOST:$REMOTE/run.log" "$OUT/" || die "the rounds were not fetched"
        ls "$OUT"
        ;;
    report)
        python3 -I - "$OUT" <<'EOF'
import glob, json, os, statistics, sys
rounds = [json.load(open(path)) for path in sorted(glob.glob(os.path.join(sys.argv[1], "round-*.json")))]
if not rounds:
    sys.exit("no rounds")
print(f"{rounds[0]['host']}, {rounds[0]['writers']} writers of {rounds[0]['bytes']} bytes, "
      f"warmed {rounds[0]['warm']:.0f} s and measured {rounds[0]['measure']:.0f} s a way\n")
print("| Round | Way | Commits a second | Flushes a second | p50 ms | p99 ms |")
print("| --- | --- | --- | --- | --- | --- |")
by_way = {}
for figures in rounds:
    for way in figures["ways"]:
        by_way.setdefault(way["way"], []).append(way)
        print(f"| {figures['round']} | {way['way']} | {way['commits_per_sec']:.0f} | {way['flushes_per_sec']:.0f} | "
              f"{way['p50_ms']:.2f} | {way['p99_ms']:.2f} |")
print("\n| Way | Commits a second, median [range] | Flushes a second, median | p99 ms, median |")
print("| --- | --- | --- | --- |")
for way, figures in by_way.items():
    commits = [figure["commits_per_sec"] for figure in figures]
    print(f"| {way} | {statistics.median(commits):.0f} [{min(commits):.0f}, {max(commits):.0f}] | "
          f"{statistics.median(f['flushes_per_sec'] for f in figures):.0f} | {statistics.median(f['p99_ms'] for f in figures):.2f} |")
EOF
        ;;
    *) die "start | status | fetch | report" ;;
esac
