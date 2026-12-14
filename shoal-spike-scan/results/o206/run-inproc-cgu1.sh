#!/bin/bash
# Raise this shell's locked memory, hold europa's tmdb node for O206's rounds and start it again on every way out, then
# run inproc-cgu1.sh, its log beside the A/B's worktrees. reef.service is never touched.
sudo -n prlimit --pid $$ --memlock=unlimited:unlimited || exit 1
trap 'sudo -n systemctl start shoal-tmdb; echo "tmdb $(systemctl is-active shoal-tmdb)"' EXIT
sudo -n systemctl stop shoal-tmdb || exit 1
sh /home/mcarson/projects/claude/shoal/shoal-spike-scan/results/o206/inproc-cgu1.sh
