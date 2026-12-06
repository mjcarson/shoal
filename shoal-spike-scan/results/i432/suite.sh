#!/bin/sh
# Item 432's old conditions, once: the whole fixture suite at six threads, its directories on
# europa's btrfs target/, europa's tmdb node left running as it was before 2026-11-26, every start
# recorded by SHOAL_FIXTURE_STARTS. No child logs: a whole suite under them writes tens of GB.
#
#   sh shoal-spike-scan/results/i432/suite.sh <label> <fixture binary>
#
# Its records go to ../shoal-benchmarks at this path (OUT).
set -u
LABEL=$1
BIN=$2
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/i432/$LABEL}
mkdir -p "$OUT/starts" "$OUT/out"
USED=$(df --output=pcent / | tail -1 | tr -dc '0-9')
if [ "$USED" -ge 85 ]; then
    echo "refusing: / is at $USED%" | tee -a "$OUT/summary.txt"
    exit 1
fi
echo "$(date -Is) $LABEL: the whole suite of $BIN, tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
T0=$(date +%s)
env -u SHOAL_CHILD_LOG SHOAL_FIXTURE_STARTS=$OUT/starts/r01.jsonl "$BIN" --test-threads 6 > "$OUT/out/r01.log" 2>&1
CODE=$?
T1=$(date +%s)
FAILED=$(grep -E '^test .* FAILED$' "$OUT/out/r01.log" | awk '{print $2}' | tr '\n' ' ')
echo "$(date -Is) r01 exit $CODE in $((T1 - T0)) s, $(grep '^test result' "$OUT/out/r01.log"), failed: ${FAILED:-none}" >> "$OUT/summary.txt"
