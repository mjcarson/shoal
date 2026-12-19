#!/bin/sh
# O220's in-process measurement on europa, O198's again with an arm at 32: what_scans_past_a_shards_places_read
# (shoal/tests/ordered_pages.rs), one shard at its default two scan places kept off physical cores 0 to 7 (so on cpu 8, clear of the tmdb node's cpus 0 to
# 7, 16 and 23), the client on cpus 12 to 14 (cpu 15 is reef's), fresh ordered scans of one sensor each, 1 to 16 at
# once and 32 past them, their entries and their whole rows, resident and after a restart, the place queue's figures
# beside each arm. Each run is one process of a side's test binary, its rounds inside it; the sides alternate by run
# (A B B A ...). Nothing on the host is changed: the tmdb node,
# reef.service and the governor are left as they are, and the run says so in its header.
#
#   SIDES="before=<binary> after=<binary>" RUNS=2 sh inproc.sh        # the A/B: before after after before, 4 rounds a side
#   QUICK=1 SIDES="before=<binary>" sh inproc.sh                      # 2 s arms, one round, 2, 16 and 32 at once
#
# A side's binary is the ordered_pages test binary of a release build at its commit, whose path `cargo test --release
# --no-run -p shoal --test ordered_pages` prints (it lands under target/release/build/shoal/<hash>/out/).
set -u
OUT=${OUT:-/home/mcarson/projects/claude/shoal-benchmarks/shoal-spike-scan/results/o220/inproc}
DATA=${DATA:-/optane/o220}
RUNS=${RUNS:-1}
ROUNDS=${ROUNDS:-2}
SECS=${SECS:-10}
IN_FLIGHT=${IN_FLIGHT:-1,2,4,8,16,32}
NAME=${NAME:-runs}
if [ "${QUICK:-0}" = 1 ]; then
    ROUNDS=1 SECS=2 IN_FLIGHT=2,16,32 NAME=quick
fi
: "${SIDES:?name each side as label=binary}"
mkdir -p "$OUT/$NAME" "$DATA"
# the sides in order, and their order turned every other run: A B B A A B B A
set -- $SIDES
count=$#
run=0
while [ "$run" -lt "$RUNS" ]; do
    if [ $((run % 4)) = 1 ] || [ $((run % 4)) = 2 ]; then
        order=$(echo "$SIDES" | tr ' ' '\n' | tac | tr '\n' ' ')
    else
        order=$SIDES
    fi
    for side in $order; do
        label=${side%%=*}
        binary=${side#*=}
        file=$OUT/$NAME/$label-run$run.md
        # nothing else glommio may run beside it, or its rings share the locked memory
        if pgrep -f "ordered_pages-|cluster_fixture-" | grep -v "^$$\$" | grep -q .; then
            echo "another test binary runs; stopping" >&2
            exit 1
        fi
        {
            echo "# O220 $label, run $run of $RUNS ($count sides)"
            echo
            echo "- binary: $binary ($(sha256sum "$binary" | cut -c1-16))"
            echo "- host: $(hostname), $(date -Is), governor $(cat /sys/devices/system/cpu/cpu8/cpufreq/scaling_governor)"
            echo "- tmdb node: $(systemctl is-active shoal-tmdb), left running; reef.service: $(systemctl is-active reef), never touched"
            echo "- rounds $ROUNDS, $SECS s an arm, in flight $IN_FLIGHT, shard off physical cores 0-7, client on cpus 12-14"
            echo
        } > "$file"
        ROUNDS=$ROUNDS SECS=$SECS IN_FLIGHT=$IN_FLIGHT SHOAL_ORDERED_DIR=$DATA \
            SHOAL_ORDERED_EXCLUDE_CORES=0,1,2,3,4,5,6,7 \
            taskset -c 12-14 "$binary" --ignored --nocapture --exact what_scans_past_a_shards_places_read \
            >> "$file" 2> "$OUT/$NAME/$label-run$run.err"
        echo "- exit $?" >> "$file"
        rm -rf "${DATA:?}"/.tmp* 2>/dev/null
    done
    run=$((run + 1))
done
