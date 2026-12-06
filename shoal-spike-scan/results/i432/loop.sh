#!/bin/sh
# Item 432's loop: the five rows that met it beside the fixture's seven heaviest, at six threads,
# ROUNDS rounds of one built fixture binary, its directories on europa's btrfs target/ (where
# every failure of item 432 ran). Each round keeps the five rows' child logs at INFO only if a row
# failed or a start's initialization took over KEEP_MS; every start is recorded by
# SHOAL_FIXTURE_STARTS. europa's tmdb node is stopped for the loop and started again on every way
# out; reef.service is never touched.
#
#   sh shoal-spike-scan/results/i432/loop.sh <label> <rounds> <fixture binary>
#
# Its records go to ../shoal-benchmarks at this path (OUT); the kept child logs, hundreds of MB a
# round, stay under target/lab/i432/logs and are never committed.
set -u
LABEL=$1
ROUNDS=$2
BIN=$3
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/i432/$LABEL}
LOGROOT=${LOGROOT:-/home/mcarson/projects/claude/shoal/target/lab/i432/logs/$LABEL}
KEEP_MS=${KEEP_MS:-5000}
FIVE="a_scrub_refused_for_now_judges_its_group_again,an_erasure_coded_write_is_atomic_at_every_crash_point,a_move_waits_out_an_arrival_down_for_a_moment,a_restore_judges_each_table_by_its_own_identity,an_aggregate_survives_a_copy_killed_under_a_page"
HEAVY="a_restore_rides_out_an_unreachable_member lost_response_retry_returns_original_result local_rehome_recovers_after_each_crash_point migration_resumes_after_each_phase_failure scheduled_scrub_quarantines_without_an_operator returning_node_catches_up_by_log_or_snapshot single_node_data_has_a_verified_cluster_migration_path"
ROWS="$(echo "$FIVE" | tr ',' ' ') $HEAVY"

mkdir -p "$LOGROOT" "$OUT/starts" "$OUT/out"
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
    STARTS=$OUT/starts/$ROUND.jsonl
    mkdir -p "$LOGS"
    T0=$(date +%s)
    # shellcheck disable=SC2086
    SHOAL_CHILD_LOG=$LOGS SHOAL_CHILD_LOG_TESTS=$FIVE SHOAL_CHILD_LOG_LEVEL=info \
        SHOAL_FIXTURE_STARTS=$STARTS \
        "$BIN" --test-threads 6 --exact $ROWS > "$OUT/out/$ROUND.log" 2>&1
    CODE=$?
    T1=$(date +%s)
    FAILED=$(grep -E '^test .* FAILED$' "$OUT/out/$ROUND.log" | awk '{print $2}' | tr '\n' ' ')
    SLOWEST=$(python3 -I -c "
import json, sys
worst = 0
for line in open(sys.argv[1]):
    worst = max(worst, json.loads(line)['elapsed_ms'])
print(worst)" "$STARTS" 2>/dev/null || echo 0)
    REFUSED=$(grep -c '"applied":false' "$STARTS" 2>/dev/null)
    # a round's logs are kept only if it failed or met a slow start
    if [ -z "$FAILED" ] && [ "$SLOWEST" -lt "$KEEP_MS" ]; then
        rm -rf "$LOGS"
        KEPT=no
    else
        KEPT=yes
    fi
    echo "$(date -Is) $ROUND exit $CODE in $((T1 - T0)) s, slowest start $SLOWEST ms, refused $REFUSED, logs kept $KEPT, failed: ${FAILED:-none}" >> "$OUT/summary.txt"
    # stop between rounds if the disk filled
    USED=$(df --output=pcent / | tail -1 | tr -dc '0-9')
    if [ "$USED" -ge 85 ]; then
        echo "$(date -Is) stopping: / is at $USED%" >> "$OUT/summary.txt"
        break
    fi
    i=$((i + 1))
done
echo "$(date -Is) $LABEL done" >> "$OUT/summary.txt"
