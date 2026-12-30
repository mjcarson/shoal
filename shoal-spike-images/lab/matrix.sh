#!/bin/sh
# X45's matrix: builds the lab's image and the probe, and runs every terminal by every way in.
#
#   lab/matrix.sh                                    # all of it, about a minute
#   TERMS=kitty WAYS="plain zellij" lab/matrix.sh    # some of it
#   ARGS="--protocol sixel" OUT=target/forced lab/matrix.sh
#   lab/matrix.sh clean                              # remove the lab's image
set -eu
cd "$(dirname "$0")/.."
tag=shoal-spike-images-lab
[ "${1:-}" = clean ] && exec docker image rm "$tag"
out=${OUT:-target/matrix}
mkdir -p "$out"
cargo build --release
[ -e target/images/photo.png ] || target/release/shoal-spike-images gen target/images
docker build -t "$tag" lab
export TERMS="${TERMS:-kitty ghostty wezterm foot xterm konsole alacritty}"
export WAYS="${WAYS:-plain tmux-off tmux-on zellij ssh ssh-slow}"

# run one of the lab's scripts in a container of its own, with two cpus
lab() { # name script [docker's options]
    docker run ${3:-} --rm --init --name "$tag-$1" --shm-size 256m --cpus 2 \
        -e TERMS -e WAYS -e ARGS -e IMAGE -e LP_NUM_THREADS=2 \
        -v "$PWD/target/release/shoal-spike-images:/probe:ro" -v "$PWD/lab:/lab:ro" \
        -v "$PWD/target/images:/images:ro" -v "$PWD/$out:/out" \
        -v "$(command -v zellij):/usr/local/bin/zellij:ro" "$tag" bash "/lab/$2"
}

# a container for each terminal and every second way in, all at once: each has its own display and ports
for term in $TERMS; do
    for half in 0 1; do
        ways=$(echo "$WAYS" | tr ' ' '\n' | awk -v half=$half 'NR % 2 == half' | tr '\n' ' ')
        [ -z "$ways" ] || (TERMS=$term WAYS=$ways lab "$term-$half" inside.sh) &
    done
done
wait
# as whoever ran this, so its sheets are theirs
lab sheets sheets.sh "--user=$(id -u)"
