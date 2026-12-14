#!/bin/bash
# raise this shell's locked memory, then run O204's rounds at one codegen unit, their log beside the A/B's worktrees
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited || exit 1
sh /home/mcarson/projects/claude/shoal/shoal-spike-scan/results/o204/inproc-cgu1.sh \
    > /home/mcarson/projects/claude/shoal/target/lab/o204-ab/inproc-cgu1.log 2>&1
