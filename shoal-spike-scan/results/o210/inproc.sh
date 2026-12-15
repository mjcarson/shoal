#!/bin/sh
# O210's in-process A/B on europa: what_an_encode_step_costs (scan_cpu), side A built at the commit before O210
# (abcf1b45, in the worktree ../shoal-o210-a) and side B at O210's, each in release with one codegen unit
# (CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1) in a target dir of its own under target/lab/o210, its build's log at
# target/lab/o210/build-<side>.log. Four rounds a side in the order A B B A A B B A, every run on mimalloc, the
# node's allocator. The one shard is kept off physical cores 0 to 7, the client on cpus 12 to 14, the data on the
# Optane wiped before each run. Europa's tmdb node is stopped and started again on every way out; reef.service is
# never touched.
#
# Run as a user unit, so it outlives the shell that starts it, with its files and locked memory unbounded:
#   systemd-run --user --unit o210-inproc -p LimitNOFILE=524288 -p LimitMEMLOCK=infinity sh <this file>
set -u
export PATH=/home/mcarson/.cargo/bin:/home/mcarson/.local/bin:$PATH
REPO=/home/mcarson/projects/claude/shoal
AB=$REPO/target/lab/o210
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o210/inproc}
DATA=/optane/o210
mkdir -p "$OUT"
# each side's test binary, as its build named it: absolute for a target dir outside the checkout it was built in, and
# relative to the repo for one inside it
bin_of() {
    named=$(sed -n "s/.*Executable tests\/scan_cpu.rs (\(.*\))/\1/p" "$AB/build-$1.log" | tail -1)
    case $named in
        /*) echo "$named" ;;
        *) echo "$REPO/$named" ;;
    esac
}
for side in a b; do
    bin=$(bin_of $side)
    [ -x "$bin" ] || { echo "side $side's scan_cpu binary is missing: $bin"; exit 1; }
done
restore() {
    rm -rf "$DATA"
    sudo -n systemctl start shoal-tmdb
    echo "$(date -Is) tmdb started again: $(systemctl is-active shoal-tmdb)" >> "$OUT/summary.txt"
}
trap restore EXIT
trap 'exit 130' INT TERM
echo "$(date -Is) start: A $(bin_of a), B $(bin_of b), reef $(systemctl is-active reef)" >> "$OUT/summary.txt"
sha256sum "$(bin_of a)" "$(bin_of b)" >> "$OUT/summary.txt"
sudo -n systemctl stop shoal-tmdb
echo "$(date -Is) tmdb $(systemctl is-active shoal-tmdb), governor $(cat /sys/devices/system/cpu/cpu8/cpufreq/scaling_governor), memlock $(ulimit -l)" >> "$OUT/summary.txt"
n=0
for side in A B B A A B B A; do
    n=$((n + 1))
    case $side in A) bin=$(bin_of a) ;; B) bin=$(bin_of b) ;; esac
    rm -rf "$DATA"
    mkdir -p "$DATA"
    SHOAL_SCAN_CPU_ALLOCATOR=mimalloc SHOAL_O188_DIR=$DATA SHOAL_O188_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 \
        "$bin" --ignored --nocapture --exact what_an_encode_step_costs > "$OUT/r$n-$side.txt" 2>&1
    echo "$(date -Is) round $n side $side exit $?" >> "$OUT/summary.txt"
done
echo "$(date -Is) every round done" >> "$OUT/summary.txt"
