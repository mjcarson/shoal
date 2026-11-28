#!/bin/sh
# O163's before and after on europa, in process: scan_edges' ignored timing, built in release from the tree before
# O163 and from O163's commit, run in turn as ORDER says, each run on a storage directory emptied first.
#
# Each run prints one line beginning `O163 `, the refusals' times and encode steps and the cell's p99s alone and
# beside back-to-back asks, which lands in $OUT/runs/r<round>-<side>.json, its whole output beside it in $OUT/logs.
# The tmdb node is stopped and the governor set to performance for the run, both put back on every way out.
# reef.service is never touched.
#
#   BEFORE=<test binary> AFTER=<test binary> sh shoal-spike-scan/results/o163/o163-ab.sh
#
# BEFORE and AFTER are scan_edges test binaries (`cargo test --release -p shoal --test scan_edges --no-run`). DIR is
# the storage root (an XFS, /optane/o163/data unless set), CPUS the cpus the whole process runs on (12-15), ORDER the
# sides by round (A is BEFORE, B is AFTER), and OUT where the records go.
set -eu

: "${BEFORE:?the before side's scan_edges binary}"
: "${AFTER:?the after side's scan_edges binary}"
DIR=${DIR:-/optane/o163/data}
CPUS=${CPUS:-12-15}
ORDER=${ORDER:-"A B B A A B B A"}
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results/o163}
TEST=what_a_refusal_past_the_budget_costs

mkdir -p "$OUT/runs" "$OUT/logs" "$DIR"

# what the host was, put back on every way out
GOVERNOR=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
TMDB=$(systemctl is-active shoal-tmdb || true)
restore() {
    sudo -n cpupower frequency-set -g "$GOVERNOR" > /dev/null || true
    if [ "$TMDB" = active ]; then
        sudo -n systemctl start shoal-tmdb || true
    fi
    rm -rf "${DIR:?}"/*
}
trap restore EXIT INT TERM

# the tmdb node stopped, the governor at performance, locked memory unlimited as a deployed node's is
if [ "$TMDB" = active ]; then
    sudo -n systemctl stop shoal-tmdb
fi
sudo -n cpupower frequency-set -g performance > /dev/null
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited

# the host's state, for the record
{
    echo "date: $(date -u +%FT%TZ)"
    echo "host: $(hostname) $(uname -r)"
    echo "governor: $GOVERNOR, performance for the run"
    echo "tmdb: $TMDB, stopped for the run"
    echo "before: $BEFORE $(sha256sum "$BEFORE" | cut -c1-16)"
    echo "after: $AFTER $(sha256sum "$AFTER" | cut -c1-16)"
    echo "dir: $DIR ($(stat -f -c %T "$DIR"))"
    echo "cpus: $CPUS"
    echo "order: $ORDER"
} > "$OUT/host.txt"

round=0
for side in $ORDER; do
    round=$((round + 1))
    case $side in
        A) bin=$BEFORE ;;
        B) bin=$AFTER ;;
        *) echo "a side is A or B, not $side" >&2; exit 1 ;;
    esac
    rm -rf "${DIR:?}"/*
    log="$OUT/logs/r$round-$side.log"
    echo "round $round, side $side"
    SHOAL_EDGES_DIR=$DIR taskset -c "$CPUS" "$bin" --ignored --exact "$TEST" --nocapture --test-threads 1 > "$log" 2>&1
    # the harness prints the line after the test's name, on its own line
    grep -o 'O163 {.*}' "$log" | sed 's/^O163 //' > "$OUT/runs/r$round-$side.json"
    test -s "$OUT/runs/r$round-$side.json"
done
