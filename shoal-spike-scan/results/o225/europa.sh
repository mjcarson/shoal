#!/bin/sh
# O225's before and after on europa, in process: page_holds' binaries named in BINS, in DIR, run one after the other
# every round, their order reversed on even rounds, as O224's europa runs were made: the shard on cpu 8 alone
# (PAGE_HOLD_EXCLUDE_CORES=0,...,7), the harness under taskset -c 9-14, storage on the Optane, mimalloc at a purge
# delay of 100 ms. Nothing on the host is changed: europa's tmdb node runs on its own cpus and reef.service is never
# touched. Run it in a user unit, so the shard may lock its buffers:
#
#   systemd-run --user --unit=o225-europa --collect -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity \
#       --setenv=DIR=$PWD/target/lab/o225/europa sh shoal-spike-scan/results/o225/europa.sh
#
# DATA is emptied before each run and removed at the end; each run's output is OUT/r<round>-<binary>-<bounds>-<budgets>.txt.
set -u
DIR=${DIR:-target/lab/o225/europa}
BINS=${BINS:-before,after}
ROUNDS=${ROUNDS:-4}
DATA=${DATA:-/optane/o225}
BOUNDS=${BOUNDS:-1024}
BUDGETS=${BUDGETS:-40,0}
PATHS=${PATHS:-walk,client}
SECS=${SECS:-8}
EXCLUDE=${EXCLUDE:-0,1,2,3,4,5,6,7}
HARNESS=${HARNESS:-9-14}
OUT=${OUT:-$DIR/out}
mkdir -p "$OUT"
# a comma list in the opposite order
reversed() {
    echo "$1" | tr ',' '\n' | sed '1!G;h;$!d' | paste -sd, -
}
# every binary there, and each one's digest recorded
for bin in $(echo "$BINS" | tr ',' ' '); do
    [ -x "$DIR/$bin" ] || { echo "no binary $DIR/$bin"; exit 1; }
    echo "$bin $(sha256sum "$DIR/$bin" | cut -c1-16)" >> "$OUT/binaries.txt"
done
echo "$(date -Is) governor $(cat /sys/devices/system/cpu/cpu8/cpufreq/scaling_governor); shoal-tmdb $(systemctl is-active shoal-tmdb); reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
trap 'rm -rf "$DATA"' EXIT
round=1
while [ "$round" -le "$ROUNDS" ]; do
    # the binaries and budgets in their order on odd rounds and reversed on even ones
    bins=$BINS
    budgets=$BUDGETS
    if [ $((round % 2)) -eq 0 ]; then
        bins=$(reversed "$BINS")
        budgets=$(reversed "$BUDGETS")
    fi
    for bin in $(echo "$bins" | tr ',' ' '); do
        rm -rf "$DATA"; mkdir -p "$DATA"
        out="$OUT/r$round-$bin-$BOUNDS-$budgets.txt"
        SHOAL_PAGE_HOLD_DIR=$DATA SHOAL_PAGE_HOLD_ALLOCATOR=mimalloc MIMALLOC_PURGE_DELAY=100 \
            PAGE_HOLD_PATHS=$PATHS PAGE_HOLD_BOUNDS=$BOUNDS PAGE_HOLD_POLL_BUDGETS=$budgets PAGE_HOLD_SECS=$SECS \
            PAGE_HOLD_EXCLUDE_CORES=$EXCLUDE taskset -c "$HARNESS" "$DIR/$bin" --ignored --nocapture --exact \
            what_a_large_partitions_page_holds_its_shard_for > "$out" 2>&1
        code=$?
        echo "$(date -Is) round $round $bin bounds $BOUNDS budgets $budgets exit $code" >> "$OUT/summary.txt"
    done
    round=$((round + 1))
done
