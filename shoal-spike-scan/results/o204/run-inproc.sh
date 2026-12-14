#!/bin/bash
# raise this shell's locked memory, then run O204's rounds, their log beside the A/B's worktrees
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited || exit 1
sh /home/mcarson/projects/claude/shoal/shoal-spike-scan/results/o204/inproc.sh \
    > /home/mcarson/projects/claude/shoal/target/lab/o204-ab/inproc.log 2>&1
