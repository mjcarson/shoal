#!/bin/sh
# O191's in-process A/B on europa: one release binary a harness, a page's reading on held and on alternating inside
# it (faults::hold_read_on). what_a_scattered_listing_reads (listings), four listings a side at 16 KiB and 1 KiB, and
# what_a_merge_costs (scan_cpu) with SHOAL_O191_AB, eight runs a way a state on mimalloc, O211's allocator. The one
# shard is kept off physical cores 0 to 7, the client on cpus 12 to 14, the data on the Optane wiped before each
# harness. Europa's tmdb node is stopped and started again on every way out; reef.service is never touched.
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o191/inproc}
DATA=/optane/o191
mkdir -p "$OUT"
restore() {
    rm -rf "$DATA"
    sudo -n systemctl start shoal-tmdb
    echo "$(date -Is) tmdb started again: $(systemctl is-active shoal-tmdb)" >> "$OUT/summary.txt"
}
trap restore EXIT
trap 'exit 130' INT TERM
cd "$REPO"
echo "$(date -Is) start at $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- shoal shoal-core shoal-proto || echo ' with changes'), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
# each harness's binary, built one after the other before the node is held
for test in listings scan_cpu; do
    cargo test --release -p shoal --test $test --no-run > "$OUT/build-$test.log" 2>&1 || { echo "build $test failed"; exit 1; }
done
bin_of() {
    sed -n "s/.*Executable tests\/$1.rs (\(.*\))/\1/p" "$OUT/build-$1.log" | tail -1
}
sudo -n systemctl stop shoal-tmdb
echo "$(date -Is) tmdb $(systemctl is-active shoal-tmdb), governor $(cat /sys/devices/system/cpu/cpu8/cpufreq/scaling_governor)" >> "$OUT/summary.txt"
rm -rf "$DATA"; mkdir -p "$DATA"
SHOAL_LISTING_RUNS=4 SHOAL_LISTING_DIR=$DATA SHOAL_LISTING_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
    "$REPO/$(bin_of listings)" --ignored --nocapture --exact what_a_scattered_listing_reads > "$OUT/listing.txt" 2>&1
echo "$(date -Is) listing exit $?" >> "$OUT/summary.txt"
rm -rf "$DATA"; mkdir -p "$DATA"
SHOAL_O191_AB=1 SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O189_DIR=$DATA SHOAL_O189_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
    "$REPO/$(bin_of scan_cpu)" --ignored --nocapture --exact what_a_merge_costs > "$OUT/merge.txt" 2>&1
echo "$(date -Is) merge exit $?" >> "$OUT/summary.txt"
