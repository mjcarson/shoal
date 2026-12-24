#!/bin/bash
# O232's count: one run of what_a_body_in_partitions_costs on side A's binary, on stock mimalloc, with o232-copies.bt
# counting the copies its shard (cpu 8) makes afresh. Raises this shell's locked memory and holds europa's tmdb node for
# the run, starting it again on every way out; reef.service is never touched. The run's lines and the counts go to OUT.
#
#   bash run-count.sh > /home/mcarson/projects/claude/shoal/target/lab/o232-ab/count.log 2>&1
set -u
HERE=/home/mcarson/projects/claude/shoal/shoal-spike-scan/results
AB=/home/mcarson/projects/claude/shoal/target/lab/o232-ab
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o232/count}
DATA=/optane/o232
# side A's test binary, as its build named it
BIN=$(sed -n 's/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p' "$AB/build-A.log" | tail -1)
[ -x "$BIN" ] || { echo "side A's binary is missing: $BIN"; exit 1; }
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited || exit 1
BPF=""
# the tracer stopped and the tmdb node back, however the run ends
restore() {
    [ -n "$BPF" ] && sudo -n kill -INT "$BPF" 2>/dev/null && sleep 1
    sudo -n systemctl start shoal-tmdb
    echo "shoal-tmdb $(systemctl is-active shoal-tmdb)"
}
trap restore EXIT
trap 'exit 1' INT TERM HUP
sudo -n systemctl stop shoal-tmdb || exit 1
mkdir -p "$OUT"
rm -rf "$DATA"
mkdir -p "$DATA"
# the counter attached to the program's file before it starts
sudo -n bpftrace "$HERE/o232-copies.bt" 8 "$BIN" > "$OUT/copies.txt" 2>&1 &
BPF=$!
# wait until its probe is attached
for _ in $(seq 1 60); do
    grep -q "^T " "$OUT/copies.txt" 2>/dev/null && break
    sleep 1
done
grep -q "^T " "$OUT/copies.txt" || { echo "the counter never attached"; cat "$OUT/copies.txt"; exit 1; }
SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O175_DIR=$DATA SHOAL_O175_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
    "$BIN" --ignored --nocapture --exact what_a_body_in_partitions_costs > "$OUT/run.txt" 2>&1
echo "run exit $?"
rm -rf "$DATA"
