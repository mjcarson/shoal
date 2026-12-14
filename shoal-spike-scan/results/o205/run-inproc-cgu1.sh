#!/bin/bash
# raise this shell's locked memory, then run O205's rounds at one codegen unit, their log beside the A/B's worktrees
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited || exit 1
sh /home/mcarson/projects/claude/shoal/shoal-spike-scan/results/o205/inproc-cgu1.sh \
    > /home/mcarson/projects/claude/shoal/target/lab/o205-ab/inproc-cgu1.log 2>&1
