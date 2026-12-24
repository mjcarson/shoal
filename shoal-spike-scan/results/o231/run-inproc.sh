#!/bin/bash
# O231's rounds: raise this shell's locked memory, hold europa's tmdb node for the rounds and start it again on every way
# out, then run each set SETS names ("system mimalloc" unless named) through inproc.sh, QUICK, RUNS, NAME and ABC passed
# on.
# reef.service is never touched. Its log goes beside the A/B's worktrees:
#
#   bash run-inproc.sh > /home/mcarson/projects/claude/shoal/target/lab/o231-ab/inproc.log 2>&1
#   ABC=1 bash run-inproc.sh > /home/mcarson/projects/claude/shoal/target/lab/o231-ab/abc.log 2>&1
set -u
HERE=/home/mcarson/projects/claude/shoal/shoal-spike-scan/results/o231
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited || exit 1
# the tmdb node back, however the rounds end
restore() {
    sudo -n systemctl start shoal-tmdb
    echo "shoal-tmdb $(systemctl is-active shoal-tmdb)"
}
trap restore EXIT
trap 'exit 1' INT TERM HUP
sudo -n systemctl stop shoal-tmdb || exit 1
for alloc in ${SETS:-system mimalloc}; do
    ALLOC=$alloc sh "$HERE/inproc.sh"
done
