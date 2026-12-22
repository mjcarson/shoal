#!/bin/sh
# O226: one git bisect step, run by `git bisect run` in the worktree: build the harness at the worktree's commit,
# run it once, and call the commit good when phase first's median get is under THRESHOLD ms (bad over it, skipped
# when it does not build or run). Every step's figure is kept in steps.txt.
#
#   git -C ../shoal-o226 bisect start <bad> <good>
#   PROFILE=debug THRESHOLD=55 git -C ../shoal-o226 bisect run sh <repo>/target/lab/o226/step.sh
set -u
REPO=/home/mcarson/projects/claude/shoal
WT=/home/mcarson/projects/claude/shoal-o226
PROFILE=${PROFILE:-debug}
THRESHOLD=${THRESHOLD:-55}
SHA=$(git -C "$WT" rev-parse --short=8 HEAD)
sh "$REPO/target/lab/o226/build.sh" "$SHA" "$PROFILE" || exit 125
DIR=/optane/o226-runs/bisect-$PROFILE
OUT=$DIR/$SHA
rm -rf "$OUT"
OUT=$OUT ROUNDS=${ROUNDS:-1} sh "$REPO/target/lab/o226/run.sh" "/optane/o226-bins/$SHA-$PROFILE"
ms=$(python3 "$REPO/target/lab/o226/report.py" "$OUT" | awk -F'|' '$3 ~ / first / { gsub(/ /, "", $5); print $5 }')
[ -n "$ms" ] || exit 125
echo "$SHA $PROFILE first $ms ms $(git -C "$WT" log -1 --format=%s HEAD)" >> "$DIR/steps.txt"
awk -v ms="$ms" -v t="$THRESHOLD" 'BEGIN { exit (ms < t) ? 0 : 1 }'
