#!/bin/sh
# O191's reruns: each row its workspace run failed, alone, in /optane/shoal-target as that run was, europa's
# tmdb node stopped and started again on every way out; reef.service is never touched.
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o191/workspace}
mkdir -p "$OUT"
restore() {
    sudo -n systemctl start shoal-tmdb
    echo "$(date -Is) reruns: tmdb started again: $(systemctl is-active shoal-tmdb)" >> "$OUT/summary.txt"
}
trap restore EXIT
trap 'exit 130' INT TERM
sudo -n systemctl stop shoal-tmdb
cd /home/mcarson/projects/claude/shoal
echo "$(date -Is) reruns at $(git rev-parse --short HEAD) with the tree's changes, tmdb $(systemctl is-active shoal-tmdb), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
for row in a_scan_at_one_never_shows_an_uncommitted_write removal_grace_survives_control_leader_restart snapshot_duplicates_and_resume_are_safe; do
    env -u SHOAL_CHILD_LOG CARGO_TARGET_DIR=/optane/shoal-target CARGO_INCREMENTAL=0 \
        reef test -p shoal --test cluster_fixture -- --exact "$row" > "$OUT/rerun-$row.log" 2>&1
    echo "$(date -Is) rerun $row: exit $? $(grep -m1 '^test result' "$OUT/rerun-$row.log")" >> "$OUT/summary.txt"
done
