#!/bin/sh
# O191's recount: the workspace in /optane/shoal-target, as every recount since 2026-11-26, europa's
# tmdb node stopped and started again on every way out; reef.service is never touched.
set -u
# a user unit's PATH has no cargo
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o191/workspace}
mkdir -p "$OUT"
restore() {
    sudo -n systemctl start shoal-tmdb
    echo "$(date -Is) tmdb started again: $(systemctl is-active shoal-tmdb)" >> "$OUT/summary.txt"
}
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb
echo "$(date -Is) start at $(git -C /home/mcarson/projects/claude/shoal rev-parse --short HEAD), tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
cd /home/mcarson/projects/claude/shoal
env -u SHOAL_CHILD_LOG CARGO_TARGET_DIR=/optane/shoal-target CARGO_INCREMENTAL=0 \
    reef test --workspace --no-fail-fast -- --test-threads 6 > "$OUT/run.log" 2>&1
echo "$(date -Is) exit $?" >> "$OUT/summary.txt"
