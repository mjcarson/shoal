#!/bin/bash
# the four sides' test binaries, one after the other, each into a target dir of its own: in a shared one cargo takes the
# last side's crates as fresh, since it names a workspace's crates by their path inside it and judges them by file times
set -u
# the repository's checkout, whose worktrees shoal-gc-<side> are beside it, each at its commit, the timing patched onto both f178 ones
REPO=${REPO:-$(cd "$(dirname "$0")/../../.." && pwd)}
L=$REPO/target/lab/group-counts
mkdir -p $L/bin
export RUSTFLAGS="-C target-cpu=znver1" CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=4
rm -f $L/bin/*
while read -r name test; do
    free=$(df --output=avail -BG / | tail -1 | tr -dc 0-9)
    [ "$free" -ge 4 ] || { echo "stopped before $name: $free GB free"; exit 1; }
    started=$(date +%s)
    export CARGO_TARGET_DIR=$L/target-$name
    rm -rf "$CARGO_TARGET_DIR"
    cd $REPO/../shoal-gc-${name,,} || exit 1
    cargo test --release --no-run -p shoal --test $test > $L/build-$name.log 2>&1 || { echo "$name failed"; tail -30 $L/build-$name.log; exit 1; }
    exe=$(sed -n 's/.*Executable tests\/.*(\(.*\))/\1/p' $L/build-$name.log | tail -1)
    cp "$exe" $L/bin/$name || exit 1
    rm -rf "$CARGO_TARGET_DIR"
    (cd $L/bin && sha256sum $name >> sha256.txt)
    echo "$name at $(git rev-parse --short HEAD) built in $(( $(date +%s) - started ))s, $free GB free before"
done <<EOF
f175-A scan_aggregates
f175-B scan_aggregates
f178-A scan_groups
f178-B scan_groups
EOF
[ "$(cut -d' ' -f1 $L/bin/sha256.txt | sort -u | wc -l)" = 4 ] || { echo 'two sides are one binary'; exit 1; }
cat $L/bin/sha256.txt; ls -la $L/bin; df -h / | tail -1
