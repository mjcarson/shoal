#!/bin/sh
# Item 485's loop: its row beside the fixture's seven heaviest at six threads, ROUNDS rounds of one
# fixture binary built in /optane/shoal-target, whose children's directories are on the Optane
# (CARGO_TARGET_TMPDIR is compiled in). The row's children log the compactor, the repair and the
# groups at INFO and everything else at WARN; each round's quarantine of the follower's copy and its
# lift are read from those logs into windows.txt, and a round's logs are kept only if the row did not
# pass. europa's tmdb node is stopped for the loop and started again on every way out; reef.service
# is never touched.
#
#   sh shoal-spike-scan/results/i485/loop.sh <label> <rounds> <fixture binary>
#
# Its records go to ../shoal-benchmarks at this path (OUT); the kept child logs stay under
# target/lab/i485/logs and are never committed.
set -u
LABEL=$1
ROUNDS=$2
BIN=$3
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/i485/$LABEL}
LOGROOT=${LOGROOT:-/home/mcarson/projects/claude/shoal/target/lab/i485/logs/$LABEL}
ROW=a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired
FILTER=${FILTER:-warn,shoal_core::server::shard::repair=info,shoal_core::server::tables::storage::fs::compactor=info,shoal_core::server::shard::groups=info}
HEAVY="a_restore_rides_out_an_unreachable_member lost_response_retry_returns_original_result local_rehome_recovers_after_each_crash_point migration_resumes_after_each_phase_failure scheduled_scrub_quarantines_without_an_operator returning_node_catches_up_by_log_or_snapshot single_node_data_has_a_verified_cluster_migration_path"

mkdir -p "$LOGROOT" "$OUT/out"
# the disk first: refuse at 85%, as every lab script does
USED=$(df --output=pcent / | tail -1 | tr -dc '0-9')
if [ "$USED" -ge 85 ]; then
    echo "refusing: / is at $USED%" | tee -a "$OUT/summary.txt"
    exit 1
fi
# the tmdb node held for the loop, and put back on every way out
restore() {
    sudo -n systemctl start shoal-tmdb
    echo "$(date -Is) tmdb started again: $(systemctl is-active shoal-tmdb)" >> "$OUT/summary.txt"
}
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb
echo "$(date -Is) $LABEL: $ROUNDS rounds of $BIN, tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"

i=1
while [ "$i" -le "$ROUNDS" ]; do
    ROUND=$(printf 'r%02d' "$i")
    LOGS=$LOGROOT/$ROUND
    mkdir -p "$LOGS"
    T0=$(date +%s)
    # shellcheck disable=SC2086
    SHOAL_CHILD_LOG=$LOGS SHOAL_CHILD_LOG_TESTS=$ROW SHOAL_CHILD_LOG_LEVEL=$FILTER \
        "$BIN" --test-threads 6 --exact $ROW $HEAVY > "$OUT/out/$ROUND.log" 2>&1
    CODE=$?
    T1=$(date +%s)
    FAILED=$(grep -E '^test .* FAILED$' "$OUT/out/$ROUND.log" | awk '{print $2}' | tr '\n' ' ')
    PASSED=$(grep -cE "^test $ROW \.\.\. ok$" "$OUT/out/$ROUND.log")
    # the follower's quarantine and its lift, as its log stamps them
    QUARANTINED=$(grep -h "quarantined this shard's copy" "$LOGS"/child-*.log 2>/dev/null | cut -c1-27 | head -1)
    LIFTED=$(grep -h "lifted the quarantine" "$LOGS"/child-*.log 2>/dev/null | cut -c1-27 | head -1)
    echo "$ROUND passed $PASSED quarantined ${QUARANTINED:-never} lifted ${LIFTED:-never}" >> "$OUT/windows.txt"
    # a round's logs are kept only if the row did not pass
    if [ "$PASSED" -eq 1 ]; then
        rm -rf "$LOGS"
        KEPT=no
    else
        KEPT=yes
    fi
    echo "$(date -Is) $ROUND exit $CODE in $((T1 - T0)) s, row passed $PASSED, logs kept $KEPT, failed: ${FAILED:-none}" >> "$OUT/summary.txt"
    # stop between rounds if the disk filled
    USED=$(df --output=pcent / | tail -1 | tr -dc '0-9')
    if [ "$USED" -ge 85 ]; then
        echo "$(date -Is) stopping: / is at $USED%" >> "$OUT/summary.txt"
        break
    fi
    i=$((i + 1))
done
echo "$(date -Is) $LABEL done" >> "$OUT/summary.txt"
