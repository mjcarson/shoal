#!/bin/sh
# Item 485's acceptance: the workspace RUNS times back to back in /optane/shoal-target, at six
# threads, as every recount since 2026-11-26, europa's tmdb node stopped and started again on every
# way out; reef.service is never touched. Only item 485's row's children keep logs (its compactor,
# repair and groups at INFO), so a failure of it again can be read.
#
#   sh shoal-spike-scan/results/i485/workspace.sh <label>
set -u
# a user unit's PATH has no cargo
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
LABEL=$1
RUNS=${RUNS:-3}
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/i485/$LABEL}
LOGROOT=${LOGROOT:-/home/mcarson/projects/claude/shoal/target/lab/i485/logs/$LABEL}
ROW=a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired
FILTER=warn,shoal_core::server::shard::repair=info,shoal_core::server::tables::storage::fs::compactor=info,shoal_core::server::shard::groups=info
mkdir -p "$OUT"
# the disk first: refuse at 85%, as every lab script does
USED=$(df --output=pcent / | tail -1 | tr -dc '0-9')
if [ "$USED" -ge 85 ]; then
    echo "refusing: / is at $USED%" | tee -a "$OUT/summary.txt"
    exit 1
fi
restore() {
    sudo -n systemctl start shoal-tmdb
    echo "$(date -Is) tmdb started again: $(systemctl is-active shoal-tmdb)" >> "$OUT/summary.txt"
}
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb
cd /home/mcarson/projects/claude/shoal
echo "$(date -Is) $LABEL: $RUNS runs at $(git rev-parse --short HEAD) with the tree's changes, tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
i=1
while [ "$i" -le "$RUNS" ]; do
    RUN=$(printf 'run%d' "$i")
    mkdir -p "$LOGROOT/$RUN"
    T0=$(date +%s)
    SHOAL_CHILD_LOG=$LOGROOT/$RUN SHOAL_CHILD_LOG_TESTS=$ROW SHOAL_CHILD_LOG_LEVEL=$FILTER \
        CARGO_TARGET_DIR=/optane/shoal-target CARGO_INCREMENTAL=0 \
        reef test --workspace -j 16 --no-fail-fast -- --test-threads 6 > "$OUT/$RUN.log" 2>&1
    CODE=$?
    T1=$(date +%s)
    PASSED=$(grep -E '^test result:' "$OUT/$RUN.log" | awk '{s += $4} END {print s + 0}')
    FAILED=$(grep -E '^test result:' "$OUT/$RUN.log" | awk '{s += $6} END {print s + 0}')
    IGNORED=$(grep -E '^test result:' "$OUT/$RUN.log" | awk '{s += $8} END {print s + 0}')
    BINARIES=$(grep -cE '^test result:' "$OUT/$RUN.log")
    NAMES=$(grep -E '^test .* FAILED$' "$OUT/$RUN.log" | awk '{print $2}' | tr '\n' ' ')
    ROWSTATE=$(grep -E "^test $ROW " "$OUT/$RUN.log" | awk '{print $NF}')
    echo "$(date -Is) $RUN exit $CODE in $(( (T1 - T0) / 60 )) min, $BINARIES binaries, passed $PASSED, failed $FAILED, ignored $IGNORED, the row ${ROWSTATE:-not run}, failed: ${NAMES:-none}" >> "$OUT/summary.txt"
    i=$((i + 1))
done
echo "$(date -Is) $LABEL done" >> "$OUT/summary.txt"
