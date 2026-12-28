#!/bin/sh
# M23's exit on the lab: the rebuilt walk beside the reference cell and alone, on the lab's SSDs
# (docs/src/future-work/scans/milestones.md, M23). Run from the repository root on europa:
#
#   sh shoal-spike-scan/results/m23-lab.sh snapshot     # every host's state, before anything
#   sh shoal-spike-scan/results/m23-lab.sh check        # the exit's worktree clean and built
#   sh shoal-spike-scan/results/m23-lab.sh data         # the rounds' dataset, once, after `build`
#   QUICK=1 sh shoal-spike-scan/results/m23-lab.sh start  # one round, short arms: every arm runs
#   sh shoal-spike-scan/results/m23-lab.sh start        # the rounds, in a unit
#   CONTROL_EVERY=2 sh shoal-spike-scan/results/m23-lab.sh start   # the rounds again, a control after every two
#   CHURN_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start   # the churn, at both segment sizes
#   FALL_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start    # item 351's run: the cell alone, sampled
#   CPU_SAMPLE=1 NIC_ROUNDS="3 6" ROUNDS=6 sh shoal-spike-scan/results/m23-lab.sh start   # item 353's run
#   NODE_ENV="MIMALLOC_PURGE_DELAY=-1" ROUNDS=2 sh shoal-spike-scan/results/m23-lab.sh start   # item 353's purge test
#   sh shoal-spike-scan/results/m23-lab.sh build-drivers         # the tmdb programs, before and after
#   DRIVERS_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start  # the drivers, before and after
#   LOAD_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start     # item 357's run: the rounds' preload alone
#   KEYWORD_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start  # item 355's run: a round's Keyword capture alone
#   BIG_ONLY=1 SCANS_ALT="device_reads: 2" ALT_ROUNDS="2 3 6" sh shoal-spike-scan/results/m23-lab.sh start   # item 359's
#   REPLAY_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start   # item 359's replay: the scan's reads by fio, the cell alone
#   BIG_ONLY=1 SCANS_ALT="device_time: 1ms" ALT_EVENT_TIMEOUT=225 ALT_ROUNDS="2 3 6" sh shoal-spike-scan/results/m23-lab.sh start   # its twin
#   CELL_ONLY=1 AB_A=<wt> AB_B=<wt> AB_B_ENV="KEY=value" sh shoal-spike-scan/results/m23-lab.sh start   # the cell alone, A against B
#   KEYWORD_ONLY=1 AB_SIDES=1 AB_A=<wt> AB_B=<wt> sh shoal-spike-scan/results/m23-lab.sh start   # Keyword rounds, A against B
#   BIG_ONLY=1 AB_SIDES=1 AB_A=<wt> AB_B=<wt> sh shoal-spike-scan/results/m23-lab.sh start       # Big rounds, A against B
#   sh shoal-spike-scan/results/m23-lab.sh rewrite-data          # O150's cell of its first rows alone, once, after `data`
#   REWRITE_ONLY=1 AB_A=<wt> AB_B=<wt> sh shoal-spike-scan/results/m23-lab.sh start   # O150's rounds: the cell overwriting archived rows
#   MIXED_ONLY=1 AB_A=<wt> AB_B=<wt> AB_A_WAL=buffered AB_B_WAL=shared sh shoal-spike-scan/results/m23-lab.sh start   # O151's mixed bench
#   CELL_ONLY=1 CELL_ARMS=rw50,insert100 CELL_RESTART=1 AB_A_SEGMENT=10MiB AB_B_SEGMENT=40MiB sh shoal-spike-scan/results/m23-lab.sh start   # O149's cell
#   MIXED_ONLY=1 AB_A_SEGMENT=10MiB AB_B_SEGMENT=40MiB sh shoal-spike-scan/results/m23-lab.sh start   # O149's mixed bench
#   BIG_ONLY=1 AB_SIDES=1 AB_A_SEGMENT=10MiB AB_B_SEGMENT=40MiB sh shoal-spike-scan/results/m23-lab.sh start   # O149's Big rounds
#   CELL_ONLY=1 CELL_ARMS=rw50,insert100 AB_ORDER="A B C C B A A B C C B A" AB_A_IOWQ=own AB_B_IOWQ=control AB_C_IOWQ=spare \
#       sh shoal-spike-scan/results/m23-lab.sh start   # O147's cell, three sides
#   BIG_ONLY=1 AB_SIDES=1 AB_A_BENCH="--scan-copies followers" AB_B_BENCH="--scan-copies voters" \
#       sh shoal-spike-scan/results/m23-lab.sh start   # X38's Big rounds, one worktree, the driver's copies A against B
#   BIG_ONLY=1 AB_SIDES=1 AB_A_SCANS="ceiling: 100MiB" AB_B_SCANS="ceiling: 256MiB" \
#       sh shoal-spike-scan/results/m23-lab.sh start   # O208's Big rounds, one worktree, the nodes' scan settings A against B
#   BIGCELL_ONLY=1 AB_ORDER="A C B B C A A C B B C A" AB_B_POLL=4 AB_C_WALDEV=null \
#       sh shoal-spike-scan/results/m23-lab.sh start   # X44: a side-round's Big round then its cell round, hosts moved by side
#   BIGCELL_ONLY=1 PACED_RATE=0 AB_ORDER="B C C B B C C B" \
#       AB_C_LEVELS="device_time: 1s; link_share: null; disk: {ceiling: 64GiB, trickle: 64GiB}" \
#       sh shoal-spike-scan/results/m23-lab.sh start   # M40's exit: the cell beside a whole scan at Bulk, B the defaults, C unpaced
#   DRIVERS_ONLY=1 DRIVERS_SIDES=after DRIVERS_SPEC="--objects get100 ..." \
#       sh shoal-spike-scan/results/m23-lab.sh start   # M40's exit: a rebuild and a scrub under Standard gets at saturation
#   DRIVERS_ONLY=1 DRIVERS_SIDES="base shut ceiling" DRIVERS_LEVELS="shut=hold: 1s" \
#       DRIVERS_DEVICES="ceiling=recovery_ceiling: 16MiB" DRIVERS_SPEC="..." \
#       sh shoal-spike-scan/results/m23-lab.sh start   # item 549's cause: one build as three sides, by their settings
#   sh shoal-spike-scan/results/m23-lab.sh status | stop | fetch | verify
#
# One build, the product at the exit's commit, in a clean worktree under $LAB with X16's schema's
# programs built in its target/deploy for znver1 (`build`). A round is one cluster, `m23`, on X16's
# hosts and cores at NODE_MEMORY a node and every scan setting the product's own default, bootstrapped
# fresh and destroyed after: a short run that preloads it, then two captures of it, attached, each
# after a restart so every row starts from its archives, as X16's were: the cell beside a full scan
# of Big, with Big and Keyword scanned alone, and the cell beside a full scan of Keyword. Keyword,
# the TMDB csv's keyword rows and the exit's stand-in for MovieByKeyword, is written into by a paced
# stream of inserts all the while, so its partitions are resident overlays when a scan reads them.
#
# The rounds run again (2026-10-31) on a cell whose feed never wraps inside an arm: the first exit's
# Cell of 300,000 rows left an arm 200,000 to insert, which ran out 88 to 103 s in, past which its
# inserts overwrote the rows the arm had written. Its inserts fell to three fifths of their rate 8 to
# 29 s before that, and a cell that never wraps falls at the same point, item 351's (2026-11-01).
# That fall is the lab's 970 EVOs, whose flush triples about 75 s into the cell's synced writes and
# holds until they rest (FALL_ONLY=1 found it), so every cell arm of the rounds again is warmed 100 s
# before it measures, past it. `data` writes Cell again
# at CELL_ROWS rows, the first 300,000 the same bytes as X16's, beside X16's own Big and Keyword
# linked in, and every capture is refused once its cell's feed wraps. A cell that never wraps keeps
# every row it inserts, about 4 KB of a Zen1 node's memory each, so the nodes run at 6 GiB, not the
# first exit's 4. DATASET=target/lab/x16/dataset NODE_MEMORY=4Gi runs the first exit's rounds, and
# CONTROL_SECS=120 its control.
#
# The control is a round whose Keyword capture is the cell alone, after the same preload, Big capture
# and restart, measured CONTROL_SECS past the same 100 s warmup, so the cell's own drift over a whole
# scan's seconds is told from what a scan beside it adds; m23-report.py cuts it at each table's scans
# as the rounds marked them. The first exit ran CONTROL_ONLY=1 after its rounds, two of 120 s, cut at
# their feed's wrap. The rounds again (2026-11-03) run CONTROL_EVERY=2: a control round after every
# two scan rounds, numbered in turn, each 270 s, past the longest whole scan of Big beside the cell
# (237 s, 18 s after the arm's measuring began, and 10 s after it), about 590,000 of the cell's rows.
#
# The churn (CHURN_ONLY=1) runs at each of SEGMENTS, a cluster of its own each with its WAL's
# segments that size: Big loaded and scanned alone once, then an hour of inserts and overwrites into
# it from X17's churn dataset, then a restart and Big scanned alone again, so the partitions a
# device read of a churned table are measured at today's segments and at larger merge blocks.
#
# The drivers (DRIVERS_ONLY=1) are measured before and after M23 by the bench's own copy of
# tmdb_cluster.yaml, two pool devices a host (F88's second devices, m16-lab.sh's), from a worktree at
# each side's commit with the tmdb programs built in it: rw50 at 1 MiB and two in flight, beside no
# event, a device failed, a deep scrub asked and a device drained, each run on a cluster of its own,
# the sides alternating by round, before first in odd ones. A device arm runs until its moves settle
# and a scrub's until its pass ends, so each arm's during window is the drivers' work as it ran.
#
# Item 353's run (CPU_SAMPLE=1) samples every host's cpus each second beside a scan round's
# captures (m23-cpu-sample.sh, pinned to SAMPLER_CPU, clear of every shard), so a shard's long steps
# can be read beside the interrupts its cpu took; NIC_ROUNDS names the rounds whose Zen1 hosts take
# their NIC's interrupt on NIC_CPU instead of a shard's cpu, moved after the round's bootstrap and
# put back exactly after its teardown and on every way out: the old effective cpu written first,
# then the old list, which x86 keeps a target already inside. Each move is recorded in
# m23-host-changes.txt and every NIC's affinity is in the snapshot `verify` checks.
#
# NODE_ENV names variables every host's node runs with, `KEY=value` separated by spaces: a drop-in
# on the side node's unit (shoal-m23.service.d/m23-env.conf) written before a round's bootstrap and
# removed at its teardown and on every way out, each node's own environment read back from /proc
# after every restart into the round's captures (env.txt). Item 353's purge test runs the rounds with
# mimalloc's purge of freed pages off (MIMALLOC_PURGE_DELAY=-1), so a capture's long step is told from
# the allocator's madvise inside it (2026-11-02).
#
# Item 359's run (BIG_ONLY=1) is a round's preload and its Big capture alone, BIG_ROUNDS times, the
# capture beside every host's devices and node threads sampled each second (m23-fall-sample.sh, pinned
# to SAMPLER_CPU) and every member's own figures read each second (`stats --json --watch 1`), so the
# cell's slow reads beside a scan of Big are read by the member that served them, its device and its
# shards (m23-i359-report.py). The rounds named in ALT_ROUNDS are bootstrapped with SCANS_ALT's scan
# settings in place of SCANS', each round's kept beside its samples (scans.txt) (2026-11-04).
#
# Its replay (REPLAY_ONLY=1) asks the device alone: fewer scan reads in flight cut the scan's rate
# ninefold, its loop work with its reads, so they could not tell the drive from the shard loop. A
# round is a preload, the Big capture's first three arms (the cell alone, Big and Keyword scanned
# alone), then the cell alone for REPLAY_ARM's arm. REPLAY_AT seconds after that arm's capture
# begins, about where a scan is asked, fio on REPLAY_HOSTS reads a file of its own on the node's own
# 970 EVO as the scan read the device: REPLAY_IOPS reads a second of REPLAY_BSSPLIT's sizes, Poisson
# spaced, up to sixteen in flight, for REPLAY_SECS, a whole scan of Big's length. The rounds in
# REPLAY_OFF_ROUNDS keep the same times and run no fio, the control. Each fio's own start and end are
# kept beside the samples (replay-<host>.txt, fio-<host>.json). Its file is written once, in
# REPLAY_DIR, before the first round, and removed with the directory on every way out.
#
# Its twin (BIG_ONLY=1 with SCANS_ALT="device_time: 1ms" and ALT_EVENT_TIMEOUT) asks whether a scan
# raised the cell's read p99 at all. Neither control so far was the scan arm's twin: one followed a
# restart, the replay's a capture of its own, and the replay's climbed further with nothing beside it.
# The twin is the same capture's fourth arm with its scan paced to a seventy-fifth of the default
# share, its event cut at a whole scan's length, so its windows are the default scan's.
#
# The tmdb node, the hosts' maintenance timers and their governors are held for the whole run and
# put back on every way out; every change is recorded in m23-host-changes.txt, which `verify` checks
# against the snapshot. Never edit this file while a run's unit runs: `start` runs a copy of it.
# Never touch /, /xfs and /optane beyond the side cluster's own `/xfs/shoal-m23` and
# `/optane/shoal-m23`, which its bootstrap makes and its destroy removes.
set -u

REPO=$(pwd)
LAB=${LAB:-target/lab/m23}
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
OUT=${OUT:-../shoal-benchmarks/shoal-spike-scan/results}
case $LAB in /*) ;; *) LAB=$REPO/$LAB ;; esac
case $OUT in /*) ;; *) OUT=$REPO/$OUT ;; esac
BUILD=${BUILD:-$LAB/wt-m23}
# a tree named from the repository, made absolute, since a build and the admin program run from inside it
case $BUILD in /*) ;; *) BUILD=$REPO/$BUILD ;; esac
SNAP=$LAB/snap
CHANGES=$OUT/m23-host-changes.txt
HOSTS="europa titan hyperion"
# X16's dataset folder, and X17's churn dataset, which wrote them once
X16_DATASET=${X16_DATASET:-$REPO/target/lab/x16/dataset}
# the rounds' own: a cell that never wraps inside an arm beside X16's Big and Keyword, linked, in
# one place whatever LAB a run keeps its captures under
DATASET=${DATASET:-$REPO/target/lab/m23/dataset}
# the rows of its cell: 100,000 preloaded and a million to insert, an arm's at 2,375 a second
# for 420 s, 1.6 times the first exit's longest
CELL_ROWS=${CELL_ROWS:-1100000}
# a node's memory, which the cell's rows a long arm inserts stay resident in
NODE_MEMORY=${NODE_MEMORY:-6Gi}
CHURN_DATASET=${CHURN_DATASET:-$REPO/target/lab/x17/churn}
ROUNDS=${ROUNDS:-8}
# the rounds resumed (M25's exit, 2026-11-16): ROUND_FROM's round first, the controls numbered on as before
# it, and with CONTROL_FIRST=1 the control due just before it run again first, its failed captures moved
# out of the LAB's captures by hand
ROUND_FROM=${ROUND_FROM:-1}
CONTROL_FIRST=${CONTROL_FIRST:-}
# the WAL's segment sizes the churn runs at: today's default and larger merge blocks
SEGMENTS=${SEGMENTS:-"10MiB 40MiB"}
# the drivers' two sides: the commit before M23's first step and the exit's own
DRIVERS_BEFORE=${DRIVERS_BEFORE:-$LAB/wt-before}
DRIVERS_AFTER=${DRIVERS_AFTER:-$BUILD}
DRIVER_ROUNDS=${DRIVER_ROUNDS:-2}
# the sides a drivers round runs, in this order in odd rounds and reversed in even ones; M40's exit (2026-12-27)
# runs `after` alone, its rebuild and scrub on the exit's build under Standard load at saturation
DRIVERS_SIDES=${DRIVERS_SIDES:-"before after"}
# set, the drivers' inventory leaves out tmdb_cluster.yaml's `bulk` pool, its disks kept as devices no pool takes. No
# bucket is bound to it, and a scrub of a pool with nothing placed was never called served (item 548), so the bench's
# deep_scrub, which asks every pool, waited out its event's timeout whatever `fast` did; M40's exit sets it. Not needed
# since item 548 was fixed (2026-12-28, a pool with nothing placed served at once): kept to reproduce M40's exit, whose
# build waits on `bulk`
DRIVERS_NO_BULK=${DRIVERS_NO_BULK:-}
# a drivers side's Bulk level settings (item 549's cause, 2026-12-27): `side=keys` separated by "|", a side's keys
# separated by "; " as LEVELS' are, written under `levels: bulk:` in that side's inventory and into its capture's
# -levels.txt; a side it names none of runs the product's defaults. Every side but `before` runs DRIVERS_AFTER's
# build, so one build runs as several sides told apart by their settings alone
DRIVERS_LEVELS=${DRIVERS_LEVELS:-}
# a drivers side's solid state devices' settings, as DRIVERS_LEVELS names a side's (item 549's cause, 2026-12-27: a
# rebuild's `recovery_ceiling`), added to every `class: ssd` device of that side's inventory, a side's keys "; "
# separated becoming the device's ", " separated
DRIVERS_DEVICES=${DRIVERS_DEVICES:-}
OBJECTS=${OBJECTS:-$REPO/shoal-spike/results/m16-objects}
# every drivers capture's spec, M23's own unless named (M40's exit names get100 at saturation); a spec named is kept
# by a quick pass too, which shortens M23's own alone
DRIVERS_SPEC_NAMED=${DRIVERS_SPEC:+1}
DRIVERS_SPEC=${DRIVERS_SPEC:-"--objects rw50 --object-sizes 1MiB --concurrency 2 --events none,device_fail,deep_scrub,device_drain \
--duration 90 --warmup 5 --runs 1 --event-timeout 600 --allow-neighbours"}
# the driver's cpus on europa, clear of the side node's control core and shards (0-6, 16-22)
DRIVER_CPUS=12-15,28-31
# what every run of a round preloads, or takes as preloaded: the cell's first 100,000 rows, every
# row of Big and nine tenths of Keyword's, the rest inserted by the arms
PRELOAD="--attach --yes-write --preload 100% --preload-file Cell=100000 --preload-file Keyword=90%"
# the preload's own run: a few seconds of reads once the rows are in
LOAD="--workloads read100 --bundles 1 --tables Cell:1 --duration 5 --warmup 1 --runs 1"
# every capture's spec: rw50 on the cell alone at a bundle of one, Keyword written into beside it,
# the scan event a third of the way in, the clock waiting for it twenty minutes at most
# EVENT_TIMEOUT cuts every round's scan event sooner (O155's run, 2026-11-08): at two scan reads a device a
# whole scan of Big outlasted 1,200 s beside the cell, whose feed then wrapped at a million inserts
EVENT_TIMEOUT=${EVENT_TIMEOUT:-1200}
# the paced stream beside every arm of a Big round, Keyword's inserts a second, 0 for none (X43): a device's gate
# that counts a WAL's syncs as Standard I/O is shut by it, so Big's arm alone is alone only without it
PACED_RATE=${PACED_RATE:-200}
if [ "$PACED_RATE" = 0 ]; then
    PACED=""
else
    PACED="--paced Keyword --paced-workload insert100 --paced-rate $PACED_RATE"
fi
COMMON="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
$PACED --event-at 30 --event-timeout $EVENT_TIMEOUT --runs 1"
# every cell arm warmed 100 s before it measures: about 75 s into a cell's steady synced writes the
# lab's 970 EVOs change from a flush of 0.9 ms to one of 3 ms, and the cell's inserts fall to three
# fifths of their rate there and stay (item 351, the-cells-fall-is-the-drives.md), so an arm measured
# from 10 s compared windows taken in two states of the drive. Warmed past it, before, during and
# after are all in the state a busy node is in
TIMES="--duration 60 --warmup 100"
# the two captures of a round
BIG="--events none,scan --event-table Big --scan-tables Big,Keyword"
KEYWORD="--events scan --event-table Keyword"
# the control (CONTROL_ONLY=1, or among the rounds with CONTROL_EVERY): the cell alone where a round's
# Keyword capture scans, as long as the longest of its scan arms runs, so the cell's own climb over a
# long arm is told from what a scan beside it adds
CONTROL_SECS=${CONTROL_SECS:-270}
CONTROL_WARMUP=100
CONTROL_ROUNDS=${CONTROL_ROUNDS:-2}
# a control round after every this many scan rounds, none unless named
CONTROL_EVERY=${CONTROL_EVERY:-}
# item 357's run (LOAD_ONLY=1): the rounds' preload alone, LOAD_ROUNDS times, each on a cluster of its
# own, its capture keeping each member's write sheds by cause and its retries by code
LOAD_ROUNDS=${LOAD_ROUNDS:-4}
# item 355's run (KEYWORD_ONLY=1): a round's preload and its Keyword capture, the cell beside a full scan
# of Keyword, KEYWORD_ROUNDS times, each on a cluster of its own, its Big capture left out
KEYWORD_ROUNDS=${KEYWORD_ROUNDS:-4}
# item 359's run (BIG_ONLY=1): a round's preload and its Big capture, BIG_ROUNDS times, each on a
# cluster of its own, the rounds in ALT_ROUNDS bootstrapped with SCANS_ALT's scan settings
BIG_ROUNDS=${BIG_ROUNDS:-6}
SCANS_ALT=${SCANS_ALT:-}
ALT_ROUNDS=${ALT_ROUNDS:-}
# an alternate round's scan event cut at this many seconds where named, so a scan paced to almost
# nothing gives windows of a whole scan's length (item 359's twin)
ALT_EVENT_TIMEOUT=${ALT_EVENT_TIMEOUT:-}
# item 359's replay (REPLAY_ONLY=1): REPLAY_ROUNDS rounds, the ones in REPLAY_OFF_ROUNDS with no fio,
# ABBA; the scan's reads of a Zen1 host's 970 EVO over a whole scan of Big beside the cell (round 1 of
# item 359's run: 585 reads a second the disk took beyond the cell's own, 10.5 KiB each, by both the
# disk's counters and the scans' own; sixteen in flight a device at most)
REPLAY_ROUNDS=${REPLAY_ROUNDS:-4}
REPLAY_OFF_ROUNDS=${REPLAY_OFF_ROUNDS:-2 3}
REPLAY_HOSTS="titan hyperion"
REPLAY_IOPS=${REPLAY_IOPS:-585}
REPLAY_SECS=${REPLAY_SECS:-223}
REPLAY_AT=${REPLAY_AT:-135}
REPLAY_BSSPLIT=${REPLAY_BSSPLIT:-4k/50:8k/25:16k/15:32k/7:64k/3}
REPLAY_DIR=/xfs/shoal-m23-replay
REPLAY_FILE=4g
# the replay round's first capture, the Big capture's arms before its scan arm, and its arm of the
# cell alone, long enough that the replay ends inside it with seconds to spare
LEAD="--events none --scan-tables Big,Keyword"
REPLAY_ARM="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--paced Keyword --paced-workload insert100 --paced-rate 200 --duration 280 --warmup 100 --runs 1"
# the churn's runs: Big scanned alone, and an hour of inserts and overwrites into it
SCAN_ALONE="--preloaded --scan-tables Big --duration 45 --warmup 5 --runs 1"
CHURN_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Big=0%"
CHURN="--preloaded --workloads insert100 --bundles 1 --tables Big:1 --on-exhaust wrap --duration 3600 --warmup 5 --runs 1"
CHURN_LOAD_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Big=100%"
# item 351's run (FALL_ONLY=1): the cell truly alone, no paced stream and no scan, for two arms a
# rest apart, every host sampled each second; then fio alone on every host, twice the same rest apart
FALL="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--duration 200 --warmup 10 --runs 1"
FIO_SECS=200
REST_SECS=${REST_SECS:-180}
# the per-second sampler, beside this script: the unit runs copies of both from $LAB/run
SAMPLER=$(dirname "$0")/m23-fall-sample.sh
# item 353's: every cpu's time and interrupts and the node's threads a second, beside a scan round,
# on a cpu no host's node runs a shard on (the Zen1 hosts' shards are on 2-6, europa's 1-6)
CPU_SAMPLER=$(dirname "$0")/m23-cpu-sample.sh
SAMPLER_CPU=${SAMPLER_CPU:-7}
# the rounds whose Zen1 hosts take their NIC's interrupt on NIC_CPU, off every shard's cpu
NIC_ROUNDS=${NIC_ROUNDS:-}
NIC_CPU=${NIC_CPU:-7}
NIC_HOSTS="titan hyperion"
# what every host's side node runs with beside its unit's own environment, and where that is kept
NODE_ENV=${NODE_ENV:-}
NODE_DROPIN=/etc/systemd/system/shoal-m23.service.d
# the cell alone, one side against another (CELL_ONLY=1, 2026-11-05: items 352, O157, O158 and O140
# of the scans plan's "Found on the way"). Each side is a worktree built as BUILD is (`build` with
# BUILD=<it>) and an environment its nodes run with through the drop-in NODE_ENV writes; a side-round
# bootstraps the cluster fresh, preloads the cell's first 100,000 rows alone, runs CELL_ARMS warmed
# 100 s past item 351's change of flush with every member's own figures read each second, and reads
# each node's resident set and its huge pages at ready, once loaded and CELL_REST seconds after
AB_A=${AB_A:-$BUILD}
AB_B=${AB_B:-$BUILD}
AB_A_ENV=${AB_A_ENV:-}
AB_B_ENV=${AB_B_ENV:-}
AB_ORDER=${AB_ORDER:-"A B B A A B B A"}
# the WAL mode each side's inventory names (F138, O151's A/B), the engine's buffered where a side names none
AB_A_WAL=${AB_A_WAL:-}
AB_B_WAL=${AB_B_WAL:-}
WAL_MODE=${WAL_MODE:-}
# the WAL's segment size each side's inventory names (O149's A/B, 2026-11-09), the engine's default where a
# side names none; a cell, mixed or A/B round bootstraps its cluster at it, the churn at each of SEGMENTS
AB_A_SEGMENT=${AB_A_SEGMENT:-}
AB_B_SEGMENT=${AB_B_SEGMENT:-}
SEGMENT=${SEGMENT:-}
# a third side, C, which AB_ORDER may name beside A and B (O147's A/B, 2026-11-09): its worktree AB_A's
# unless named, and its environment, WAL mode and segment its own
AB_C=${AB_C:-$AB_A}
# each side's tree made absolute, as BUILD is, since it becomes BUILD for its rounds
case $AB_A in /*) ;; *) AB_A=$REPO/$AB_A ;; esac
case $AB_B in /*) ;; *) AB_B=$REPO/$AB_B ;; esac
case $AB_C in /*) ;; *) AB_C=$REPO/$AB_C ;; esac
AB_C_ENV=${AB_C_ENV:-}
AB_C_WAL=${AB_C_WAL:-}
AB_C_SEGMENT=${AB_C_SEGMENT:-}
# where each side's shards' io_uring workers and blocking threads run (O147's A/B, F139): own, control, spare
# or a list, rendered into every group's resources as `io_worker_cpus`, the engine's default where a side
# names none
AB_A_IOWQ=${AB_A_IOWQ:-}
AB_B_IOWQ=${AB_B_IOWQ:-}
AB_C_IOWQ=${AB_C_IOWQ:-}
IOWQ=${IOWQ:-}
# flags of the bench's own each side's Big and Keyword captures add (X38, 2026-11-14: `--scan-copies followers`
# against `--scan-copies voters`), so two sides of one worktree differ in how their driver scans and in
# nothing else; none where a side names none
AB_A_BENCH=${AB_A_BENCH:-}
AB_B_BENCH=${AB_B_BENCH:-}
AB_C_BENCH=${AB_C_BENCH:-}
BENCH_FLAGS=${BENCH_FLAGS:-}
# a side's scan settings in place of SCANS' (O208, 2026-12-14: `ceiling: 100MiB` against `ceiling: 256MiB`), written
# into each of its rounds' inventories, so two sides of one worktree differ in their nodes' `scans:` and in nothing
# else; SCANS' where a side names none. A Big round's scans.txt and inventory.yml say which ran
AB_A_SCANS=${AB_A_SCANS:-}
AB_B_SCANS=${AB_B_SCANS:-}
AB_C_SCANS=${AB_C_SCANS:-}
RUN_SCANS=${SCANS:-}
# a side's Bulk level settings in place of LEVELS' (M40's exit, 2026-12-27: side C's pace lifted, "device_time: 1s;
# link_share: null; disk: {ceiling: 64GiB, trickle: 64GiB}"), written into each of its rounds' inventories under
# `levels: bulk:`, since a node refuses the old `scans:` pace keys by name (F175); LEVELS' where a side names none.
# A Big round's levels.txt and every side.txt say which ran
AB_A_LEVELS=${AB_A_LEVELS:-}
AB_B_LEVELS=${AB_B_LEVELS:-}
AB_C_LEVELS=${AB_C_LEVELS:-}
RUN_LEVELS=${LEVELS:-}
# X44 (2026-11-27): a side's hosts moved for its rounds, its build and settings unchanged. AB_<side>_POLL gives
# the drive under every host's tables that many polled NVMe queues (`nvme.poll_queues`), so glommio's poll ring
# takes their reads and writes. A drive takes them up only when its driver first probes it, never at a reset,
# which keeps the queue count it probed. The Zen1 hosts' 970 EVOs are their roots' drives, so each host is booted
# again with them on its kernel's command line, every boot of the run pinned to the kernel the host ran at its
# start; europa's Optane, never its root's drive, is unbound and bound again. A host is moved only where the side
# before ran another setting, so AB_ORDER keeps a polled side's rounds together, and every host is booted (or
# bound) once into the run's own state before its first round. AB_<side>_WALDEV=null puts the Zen1 hosts'
# latency root, their WAL, control log and archive maps, on a memory-backed null_blk of NULL_GB with XFS, made
# fresh before each of the side's clusters and removed after it, their archives left on /xfs: a device apart
# whose flushes cost nothing. europa's WAL stays on its Optane, which writes through and flushes nothing
AB_A_POLL=${AB_A_POLL:-}
AB_B_POLL=${AB_B_POLL:-}
AB_C_POLL=${AB_C_POLL:-}
AB_A_WALDEV=${AB_A_WALDEV:-}
AB_B_WALDEV=${AB_B_WALDEV:-}
AB_C_WALDEV=${AB_C_WALDEV:-}
POLL=${POLL:-}
WALDEV=${WALDEV:-}
POLL_HOSTS="titan hyperion"
POLL_GRUB=/etc/default/grub.d/99-shoal-m23-poll.cfg
NULL_GB=${NULL_GB:-6}
NULL_MOUNT=/var/tmp/shoal-m23-wal
# a drive with a volatile write cache left with fewer interrupt-driven queues than it had, its poll queues taken out
# of them, stops the run unless named: a node's syncs through fewer of a 970 EVO's queues cost a quarter of its
# inserts (O171). A drive that writes through flushes nothing, lost nothing there, and may give them (europa's
# Optane, which caps at 31 queues for 32 cpus, keeps 27 beside 4 polled)
POLL_FEWER_OK=${POLL_FEWER_OK:-}
# the kernel every boot of the run takes on a Zen1 host, the one it runs at the run's start unless named. Since
# 2026-11-27 X44 names 7.0.0-44, which the hosts had installed and not booted: on 7.0.0-34 a polled read through
# the /xfs volume oopsed hyperion's kernel in device-mapper's polled completion (x44/kernel/README.md)
RUN_KERNEL=${RUN_KERNEL:-}
# a round's device evidence at its start and end (m23-dev-snap.sh): every NVMe's counters and interrupts, its
# queues by type, every device's io_poll
DEV_SNAP=$(dirname "$0")/m23-dev-snap.sh
# KEYWORD_ONLY's and BIG_ONLY's rounds one side against another (AB_SIDES=1, 2026-11-08, the scans plan's
# After M23 optional box): round n is the nth side of AB_ORDER, its build AB_A's or AB_B's and its
# environment AB_A_ENV's or AB_B_ENV's, as a cell side-round's are; the side is written beside the round's
# captures (m23-r<n>-side.txt) and into a Big round's samples (side.txt), which m23-i359-report.py and
# o155-report.py group rounds by. A run of both settings names each in a LAB of its own
AB_SIDES=${AB_SIDES:-}
# O150's rounds (REWRITE_ONLY=1): the cell overwriting rows archived before a restart, side against side
# by AB_ORDER. REWRITE_DATASET's cell is the rounds' first REWRITE_ROWS rows twice over: a side-round
# bootstraps the cluster fresh, preloads the first copy alone, restarts so every row starts from its
# archives, then runs rw50 on the cell, whose feed inserts the second copy, so every insert overwrites a
# row archived (a feed inserts only rows its preload did not take, a repeated key as an overwrite, and
# wraps onto the second copy again), warmed 100 s past item 351's change of flush and measured CELL_SECS,
# every member's own figures read each second. Its capture keeps each host's device counters, which give
# the device reads an insert; the wrap guard is skipped for it alone
REWRITE_DATASET=${REWRITE_DATASET:-$REPO/target/lab/o150/dataset}
REWRITE_ROWS=${REWRITE_ROWS:-100000}
REWRITE_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=$REWRITE_ROWS"
# O151's mixed bench (MIXED_ONLY=1, 2026-11-09), round 14's, which F60 lost on: a side-round a TMDB side cluster,
# `o151mix`, bootstrapped fresh with its side's WAL mode (AB_A_WAL, AB_B_WAL) from its side's worktree, its tmdb
# programs built there; the whole csv loaded and timed, then MIXED_SECS of the loader's `drive` at its default mix
# (get 70, keyword 15, update 10, insert 5; eight workers of 128 in flight), every host's whole NVMe sampled each
# second for its flushes; MIXED_LIMIT loads the csv's first rows alone, for a quick pass. Its pool's device a host is
# a directory made under the SSD's mount for the run and removed after it, recorded in the host changes
MIXED_CSV=${MIXED_CSV:-$HOME/datasets/TMDB_movie_dataset_v11.csv}
MIXED_SECS=${MIXED_SECS:-120}
MIXED_LIMIT=${MIXED_LIMIT:-}
CELL_ARMS=${CELL_ARMS:-rw50,read100}
CELL_SECS=${CELL_SECS:-120}
CELL_REST=${CELL_REST:-60}
# a cell side-round's node restarted under the cell (O149): set, a third capture runs rw50 for RESTART_SECS
# and hyperion is restarted RESTART_AT seconds into its measured window by `reconfigure --force`, which
# waits until the node itself is caught up. Not the bench's kill event: the bench never takes a node of an
# attached cluster down, and its catch up reads the lag of a member that stayed up, where a restarted node's
# groups still starting read as none (Resolved #137). A clean stop seals and merges nothing, so the node
# replays what a killed one would
CELL_RESTART=${CELL_RESTART:-}
# O195 (2026-12-10): ALLOCTRACE set, a cell side-round traces every host's node through its cell capture with
# o195-bursts.bt, pinned to SAMPLER_CPU, into the round's mem directory (bursts-<host>.trace): each burst of the node's
# returns to the kernel (MADV_DONTNEED, MADV_FREE and munmap back to back, each begun within 20 us of the last one's
# end) past 50 us, and a line a second of its bursts, returns, TLB shootdowns and faults. `fetch` copies them gzipped
# beside the round's memory figures, and o219/lab-alloc-report.py reads them by host and side over each arm's window
ALLOCTRACE=${ALLOCTRACE:-}
ALLOCTRACE_BT=$(dirname "$0")/o195-bursts.bt
ALLOCTRACERS=""
# O219 (2026-12-19): PRICETRACE set beside ALLOCTRACE, every host's node is traced by o219-price.bt too, into the
# round's mem directory (price-<host>.trace): the price each budgeted piece of the libmimalloc-sys fork's purge was
# sized by, read from the fork's exported mi_purge_piece_units, each episode and each return by its length.
# `fetch` copies them gzipped beside the bursts, and o219/lab-price-report.py reads them
PRICETRACE=${PRICETRACE:-}
PRICETRACE_BT=$(dirname "$0")/o219-price.bt
# O222 (2026-12-21): FAULTTRACE set, a cell side-round traces every host's node through its cell capture with
# o222/o222-faults.bt, pinned to SAMPLER_CPU, into the round's mem directory (faults-<host>.trace): each huge page the
# node's threads fault in with its allocation's time, and each direct compaction and reclaim, on the monotonic clock.
# Each host's free 2 MiB blocks and its THP and compaction counters are written as the trace starts and ends
# (hosts-mm.txt), and each host's O222STEP lines, the hand-off steps a `loop-profile` build logged past 128 µs, are
# taken from its journal (steps-<host>.txt) before the cluster goes. `fetch` copies them gzipped, and o222/report.py
# joins each step to the faults inside it
FAULTTRACE=${FAULTTRACE:-}
FAULTTRACE_BT=$(dirname "$0")/o222/o222-faults.bt
FAULTTRACERS=""
RESTART_SECS=${RESTART_SECS:-240}
RESTART_AT=${RESTART_AT:-40}
# the cell's first rows alone, and a few seconds of reads once they are in
CELL_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000"
CELL_LOAD="--workloads read100 --bundles 1 --tables Cell:1 --duration 5 --warmup 1 --runs 1"
# how long a restarted cluster settles once every member is up, its leaders moved where they lead
SETTLE=30
# how long the idle cluster is sampled before each churn scan, its background cpu
IDLE_SECS=${IDLE_SECS:-30}
if [ -n "${QUICK:-}" ]; then
    PRELOAD="$PRELOAD --preload-file Big=10%"
    CHURN_LOAD_PRELOAD="--attach --yes-write --preload 0% --preload-file Cell=100000 --preload-file Big=10%"
    TIMES="--duration 10 --warmup 2"
    if [ -z "$DRIVERS_SPEC_NAMED" ]; then
        DRIVERS_SPEC="--objects rw50 --object-sizes 1MiB --concurrency 2 --events none,device_fail --duration 15 --warmup 2 \
--runs 1 --event-timeout 300 --allow-neighbours"
    fi
    SCAN_ALONE="--preloaded --scan-tables Big --duration 10 --warmup 2 --runs 1"
    CHURN="--preloaded --workloads insert100 --bundles 1 --tables Big:1 --on-exhaust wrap --duration 30 --warmup 2 --runs 1"
    FALL="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap --duration 20 --warmup 2 --runs 1"
    FIO_SECS=20
    REST_SECS=10
    CONTROL_SECS=10
    CONTROL_WARMUP=2
    # the replay's arm 40 s past a 2 s warmup, its fio 20 s from about 15 s in
    REPLAY_ARM="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--paced Keyword --paced-workload insert100 --paced-rate 200 --duration 40 --warmup 2 --runs 1"
    REPLAY_AT=22
    REPLAY_SECS=20
fi
# the control's spec, once QUICK has had its say on its length
CONTROL="--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap \
--paced Keyword --paced-workload insert100 --paced-rate 200 --duration $CONTROL_SECS --warmup $CONTROL_WARMUP --runs 1"

# run a script on a host, fed on stdin to `sh -s` so no login shell reads it; europa is here
on() {
    host=$1; shift
    if [ "$host" = europa ]; then printf '%s\n' "$*" | sh -s; else printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s; fi
}

# append a line to the record of what was changed on the hosts
changed() {
    echo "$(date -u +%FT%TZ) $*" >> "$CHANGES"
}

die() {
    echo "m23-lab: $*" >&2
    exit 1
}

# ---------------------------------------------------------------------------------------------
# a host's state, before and after

snapshot_host() {
    sn_host=$1; sn_label=$2
    sn_dir="$SNAP/$sn_host-$sn_label"
    mkdir -p "$sn_dir"
    on "$sn_host" "systemctl list-unit-files --state=enabled --no-legend --plain | awk '{print \$1}' | sort" > "$sn_dir/units-enabled.txt"
    on "$sn_host" "systemctl list-units --all --plain --no-legend 'shoal-*' | awk '{print \$1, \$3}' | sort" > "$sn_dir/units-shoal.txt"
    on "$sn_host" "ls -d /xfs/shoal-m23* /optane/shoal-m23* /hdd/shoal-m23* /opt/shoal-deploy/m23* $NODE_DROPIN $NULL_MOUNT* 2>/dev/null; ls /etc/sysctl.d | sort" > "$sn_dir/paths.txt"
    # the kernel, how it boots and what X44 moves: every NVMe drive's queues and polling, the null device
    on "$sn_host" "uname -r; cat /proc/cmdline; ls /etc/default/grub.d | sort; sudo -n grep -E '^ *set default=' /boot/grub/grub.cfg | grep -v next_entry | head -n 1; \
        echo poll_queues \$(cat /sys/module/nvme/parameters/poll_queues); \
        for d in /sys/block/nvme*n*; do echo \$(basename \$d) \$(cat \$d/device/model) mq \$(ls \$d/mq | wc -l) io_poll \$(cat \$d/queue/io_poll); done; \
        for d in /sys/block/dm-*; do [ -e \$d ] && echo \$(basename \$d) \$(cat \$d/dm/name) io_poll \$(cat \$d/queue/io_poll); done; \
        echo null_blk \$(lsmod | grep -c '^null_blk '); findmnt -n $NULL_MOUNT; findmnt -n -o SOURCE,TARGET /optane; findmnt -n -o SOURCE,TARGET /optane2; true" > "$sn_dir/devices.txt"
    on "$sn_host" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; systemctl is-active shoal-tmdb; \
        systemctl is-active e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        cat /proc/sys/net/ipv4/tcp_slow_start_after_idle" > "$sn_dir/state.txt"
    # every NIC interrupt's cpus, which item 353's run moves and puts back
    on "$sn_host" 'for irq in $(grep -E " (enp|eno|eth)[^ ]*$" /proc/interrupts | cut -d: -f1 | tr -d " "); do
        echo "irq $irq $(cat /proc/irq/$irq/smp_affinity_list) $(cat /proc/irq/$irq/effective_affinity_list)"; done' > "$sn_dir/nic-irqs.txt"
}

cmd_snapshot() {
    for h in $HOSTS; do
        snapshot_host "$h" before
        echo "snapshot $h -> $SNAP/$h-before"
    done
}

cmd_verify() {
    vf_status=0
    for h in $HOSTS; do
        snapshot_host "$h" after
        if diff -r "$SNAP/$h-before" "$SNAP/$h-after" > "$SNAP/$h.diff"; then
            echo "$h: identical to its snapshot"
        else
            echo "$h: differs from its snapshot:"; cat "$SNAP/$h.diff"; vf_status=1
        fi
    done
    return $vf_status
}

# ---------------------------------------------------------------------------------------------
# the hosts held for a run, and put back

hold() {
    for h in $HOSTS; do hold_host "$h"; done
}

# one host held: its tmdb node and timers stopped, its governor at performance, the governor it had kept once,
# so a host booted again under the run (X44) is held again with what it had before the run
hold_host() {
    h=$1
    [ -s "$LAB/governor-$h" ] || on "$h" "cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" > "$LAB/governor-$h"
    on "$h" "sudo systemctl stop shoal-tmdb e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer; \
        while systemctl show -p ActiveState --value apt-daily.service apt-daily-upgrade.service | grep -qx -e active -e activating -e deactivating; do sleep 10; done; \
        sudo cpupower frequency-set -g performance > /dev/null"
    changed "$h: shoal-tmdb, e2scrub_all.timer, fstrim.timer, apt-daily.timer and apt-daily-upgrade.timer stopped; governor performance (was $(cat "$LAB/governor-$h"))"
}

restore() {
    for h in $HOSTS; do
        if [ -s "$LAB/governor-$h" ]; then
            rs_was=$(cat "$LAB/governor-$h")
            on "$h" "sudo cpupower frequency-set -g $rs_was > /dev/null"
        else
            rs_was="left as it is, since no hold recorded one"
        fi
        on "$h" "sudo systemctl start e2scrub_all.timer fstrim.timer apt-daily.timer apt-daily-upgrade.timer shoal-tmdb"
        changed "$h: governor $rs_was; e2scrub_all.timer, fstrim.timer, apt-daily.timer, apt-daily-upgrade.timer and shoal-tmdb started"
        rm -f "$LAB/governor-$h"
    done
}

# every root the cluster writes has room, and no host's own root, titan's syslog's, is near full
roots_ok() {
    for h in $HOSTS; do
        case $h in europa) ro_roots="/optane" ;; *) ro_roots="/xfs" ;; esac
        # and the null device a Zen1 host's WAL is on, on a side that puts it there (X44)
        if [ "$WALDEV" = null ] && [ "$h" != europa ]; then ro_roots="$ro_roots $NULL_MOUNT"; fi
        for ro_root in $ro_roots; do
            ro_used=$(on "$h" "df --output=pcent $ro_root | tail -n 1 | tr -dc '0-9'")
            [ "${ro_used:-100}" -lt 85 ] || die "$h's $ro_root is ${ro_used}% full"
        done
        ro_used=$(on "$h" "df --output=pcent / | tail -n 1 | tr -dc '0-9'")
        [ "${ro_used:-100}" -lt 96 ] || die "$h's / is ${ro_used}% full"
    done
}

# no side cluster, and no cluster the bench made, is left running on any host
no_bench_cluster() {
    for nb_host in $HOSTS; do
        nb_units=$(on "$nb_host" "systemctl list-units --all --plain --no-legend 'shoal-*-bench*' 'shoal-x16*' 'shoal-x17*' 'shoal-x18*' 'shoal-m23*' 'shoal-o151mix*' | awk '{print \$1}' | tr '\n' ' '")
        [ -z "$nb_units" ] || die "$nb_host runs ${nb_units}of a side cluster or the bench's: m23's \`destroy -i <its inventory> --yes\`, with SHOAL_DEPLOY_HOME=$LAB/state, takes it down"
    done
}

# ---------------------------------------------------------------------------------------------
# the exit's build, its cluster and its runs

build_ok() {
    [ -x "$BUILD/target/deploy/release/x16-node" ] && [ -x "$BUILD/target/deploy/release/x16" ] \
        || die "build the exit's programs in $BUILD first (\`build\`)"
    [ -z "$(git -C "$BUILD" status --porcelain --untracked-files=no)" ] || die "$BUILD has uncommitted changes"
}

# X16's schema's programs built for the Zen1 hosts in the exit's worktree, from its own target dir, as one codegen
# unit unless CARGO_PROFILE_RELEASE_CODEGEN_UNITS names another, so two sides' builds differ only by their change
# (ab-one-codegen-unit, 2026-12-14)
cmd_build() {
    [ -d "$BUILD" ] || die "no worktree at $BUILD: \`git worktree add --detach $BUILD <commit>\` beside a glommio link at $LAB/glommio"
    [ -e "$LAB/glommio" ] || die "no glommio at $LAB/glommio: link it to the repository's sibling checkout"
    (cd "$BUILD" && CARGO_TARGET_DIR="$BUILD/target/deploy" RUSTFLAGS="-C target-cpu=znver1" \
        CARGO_PROFILE_RELEASE_CODEGEN_UNITS="${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-1}" \
        cargo build -q --release -p shoal-spike-scan ${FEATURES:+--features "$FEATURES"}) || die "the build failed"
    sha256sum "$BUILD/target/deploy/release/x16-node" "$BUILD/target/deploy/release/x16"
}

cmd_check() {
    build_ok
    echo "build: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/x16-node" | cut -c1-16)"
    [ -s "$DATASET/Big.jsonl" ] && echo "dataset: $DATASET" || die "no dataset at $DATASET: \`data\` writes it"
    # the rounds' own folder holds a cell of CELL_ROWS beside X16's own Big and Keyword
    if [ "$DATASET" != "$X16_DATASET" ]; then
        ck_rows=$(wc -l < "$DATASET/Cell.jsonl")
        [ "$ck_rows" -ge "$CELL_ROWS" ] || die "$DATASET/Cell.jsonl holds $ck_rows rows, fewer than CELL_ROWS=$CELL_ROWS: \`data\` writes it again"
        for ck_table in Big Keyword; do
            [ "$DATASET/$ck_table.jsonl" -ef "$X16_DATASET/$ck_table.jsonl" ] \
                || die "$DATASET/$ck_table.jsonl is not X16's own file: \`data\` links it"
        done
        echo "cell: $ck_rows rows; Big and Keyword X16's own"
    fi
    # the churn's own dataset is needed by the churn alone
    if [ -n "${CHURN_ONLY:-}" ]; then
        [ -s "$CHURN_DATASET/Big.jsonl" ] && echo "churn: $CHURN_DATASET" || die "no churn dataset at $CHURN_DATASET: its README says how it was written"
    fi
    # and O150's rewrite folder by its rounds alone
    if [ -n "${REWRITE_ONLY:-}" ]; then
        [ -s "$REWRITE_DATASET/Cell.jsonl" ] && echo "rewrite: $REWRITE_DATASET" || die "no rewrite folder at $REWRITE_DATASET: \`rewrite-data\` writes it"
    fi
}

# O150's folder: the rounds' cell of its first REWRITE_ROWS rows alone, beside the rounds' own Big and
# Keyword linked in, so a rewrite round's feed wraps onto the rows it preloaded at once
cmd_rewrite_data() {
    [ -s "$DATASET/Cell.jsonl" ] || die "no cell at $DATASET: \`data\` writes it"
    mkdir -p "$REWRITE_DATASET"
    # the rows twice: the preload takes the first copy, and the feed inserts the second over it
    head -n "$REWRITE_ROWS" "$DATASET/Cell.jsonl" > "$REWRITE_DATASET/Cell.jsonl.tmp" || die "the rewrite cell was not written"
    head -n "$REWRITE_ROWS" "$DATASET/Cell.jsonl" >> "$REWRITE_DATASET/Cell.jsonl.tmp" || die "the rewrite cell was not written"
    mv "$REWRITE_DATASET/Cell.jsonl.tmp" "$REWRITE_DATASET/Cell.jsonl"
    for rd_table in Big Keyword; do
        ln -f "$DATASET/$rd_table.jsonl" "$REWRITE_DATASET/$rd_table.jsonl" \
            || die "$rd_table.jsonl could not be linked from $DATASET: put REWRITE_DATASET on its filesystem"
    done
    printf '`Cell.jsonl` is the first %s rows of `%s/Cell.jsonl` twice over, and `Big.jsonl` and `Keyword.jsonl` its own, linked by m23-lab.sh for O150.\n' \
        "$REWRITE_ROWS" "$DATASET" > "$REWRITE_DATASET/README.md"
    wc -l "$REWRITE_DATASET/Cell.jsonl"
}

# the rounds' dataset: a cell of CELL_ROWS written by the exit's build, beside X16's own Big and
# Keyword linked in, never copied, so the scanned tables are byte for byte the first exit's
cmd_data() {
    da_gen=$BUILD/target/deploy/release/x16-data
    [ -x "$da_gen" ] || die "build the exit's programs in $BUILD first (\`build\`)"
    [ "$DATASET" != "$X16_DATASET" ] || die "DATASET is X16's own folder, which \`data\` never writes into"
    for da_table in Big Keyword; do
        [ -s "$X16_DATASET/$da_table.jsonl" ] || die "no $da_table.jsonl in $X16_DATASET: x16-lab.sh's \`data\` writes it"
    done
    # every file renamed into place once whole, so a link to another folder's never loses its bytes
    "$da_gen" --out "$DATASET" --tables cell --cell "$CELL_ROWS" || die "the cell was not written"
    for da_table in Big Keyword; do
        ln -f "$X16_DATASET/$da_table.jsonl" "$DATASET/$da_table.jsonl" \
            || die "$da_table.jsonl could not be linked from $X16_DATASET: put DATASET on its filesystem"
    done
    printf '\n`Big.jsonl` and `Keyword.jsonl` are X16'"'"'s own files, linked from `%s` by m23-lab.sh.\n' "$X16_DATASET" >> "$DATASET/README.md"
    cat "$DATASET/README.md"
}

# the side cluster's inventory: X16's hosts and cores, every root on the SSDs, every scan setting
# the product's default, and the WAL's segments the size named if any is
inventory() {
    in_segment=${1:-}; in_path=$2
    mkdir -p "$(dirname "$in_path")"
    # the replication block: the WAL's segments the size named, and its mode a side names (F138)
    in_replication=""
    if [ -n "$in_segment" ]; then
        in_replication="$in_replication
  segment_bytes: $in_segment"
    fi
    if [ -n "${WAL_MODE:-}" ]; then
        in_replication="$in_replication
  wal_mode: $WAL_MODE"
    fi
    [ -z "$in_replication" ] || in_replication="replication:$in_replication"
    # where every shard's io_uring workers run, where a side names it (F139, O147's A/B)
    in_iowq=""
    if [ -n "${IOWQ:-}" ]; then
        in_iowq="      io_worker_cpus: $IOWQ"
    fi
    # the Zen1 hosts' roots: one on /xfs, or on a side that puts their WAL apart (X44) the latency root, which
    # holds the WAL, the control log and the archive maps, on the null device and the archives left on /xfs
    if [ "${WALDEV:-}" = null ]; then
        in_zen1_roots="      latency: $NULL_MOUNT/shoal-m23
      throughput: /xfs/shoal-m23"
    else
        in_zen1_roots="      latency: /xfs/shoal-m23"
    fi
    # a scan setting moved from the product's default for a trial run, as SCANS="device_reads: 16", several
    # separated by "; " (X43's side C, 2026-12-24: "ceiling: 64GiB; trickle: 64GiB; device_time: 1s")
    if [ -n "${SCANS:-}" ]; then
        in_scans="scans:
  $(printf '%s\n' "$SCANS" | sed 's/; */\
  /g')"
    else
        in_scans=""
    fi
    # a Bulk level setting moved from the product's default (M40's exit's side C), several separated by "; ",
    # written under `levels: bulk:` as F175 named them
    if [ -n "${LEVELS:-}" ]; then
        in_levels="levels:
  bulk:
    $(printf '%s\n' "$LEVELS" | sed 's/; */\
    /g')"
    else
        in_levels=""
    fi
    cat > "$in_path" <<YAML
# M23's side cluster on the lab, written by m23-lab.sh: X16's schema on tmdb_cluster.yaml's hosts
# and cores, a node's memory $NODE_MEMORY, every scan setting the product's default
name: m23
server: $BUILD/target/deploy/release/x16-node
ports:
  client: 12700
  peer: 12701
  control: 12702
replication_factor: 3
control_voters: 3
$in_replication
$in_scans
$in_levels
groups:
  bd795i:
    storage:
      latency: /optane/shoal-m23
    resources:
      cores: 6
      memory: $NODE_MEMORY
      control_core_shared: false
$in_iowq
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
$in_zen1_roots
    resources:
      cores: 5
      memory: $NODE_MEMORY
      control_core_shared: false
$in_iowq
    wal_commit_delay: 2ms
tracing: Warn
user: shoal
admin: admin
nodes:
- name: europa
  address: 172.16.2.10
  group: bd795i
- name: titan
  group: v1000
- name: hyperion
  group: v1000
YAML
}

# one of the exit's admin commands, from its worktree's project, its deployments under $LAB alone
m23_cmd() {
    # shellcheck disable=SC2068
    (cd "$BUILD/shoal-spike-scan" && SHOAL_BIN_DIR="$LAB/state/bin" SHOAL_DEPLOY_HOME="$LAB/state" \
        taskset -c $DRIVER_CPUS "$BUILD/target/deploy/release/x16" "$@")
}

# one run of the cluster, driven by the exit's admin program from its worktree, which the bench
# refuses to measure if it is dirty
capture() {
    cp_label=$1; cp_flags=$2; cp_preload=$3; cp_dataset=${4:-$DATASET}
    cp_out=$LAB/captures/$cp_label
    roots_ok
    echo "== $(date -u +%FT%TZ) $cp_label ($(git -C "$BUILD" rev-parse --short HEAD))"
    # shellcheck disable=SC2086
    # every node's threads at the start and the end, so a shard's time off its cpu is read over the capture (O147)
    node_threads "$LAB/captures/$cp_label-threads.txt" start
    m23_cmd bench run -i "$LAB/inventories/m23.yml" --dataset "$cp_dataset" $cp_preload $cp_flags \
        --basic --label "$cp_label" --out "$cp_out" ${OVERWRITE:+--overwrite} || { kernel_clean "$cp_label"; die "the capture $cp_label failed"; }
    node_threads "$LAB/captures/$cp_label-threads.txt" end
    # the cell's workload is its own only while every insert is a row its arm has not written; X16's
    # own cell, which the first exit's rounds ran, wraps by design
    if [ "$cp_dataset" = "$DATASET" ] && [ "$DATASET" != "$X16_DATASET" ]; then
        cell_unwrapped "$cp_out/bench.json"
    fi
    return 0
}

# refuse a capture whose cell's feed wrapped inside an arm: past a wrap the cell overwrites the rows
# its arm wrote, a workload of its own, and every later round would wrap as this one did
cell_unwrapped() {
    cu_wrapped=$(python3 -I -c 'import json, sys
capture = json.load(open(sys.argv[1]))
for arm in capture["arms"]:
    for run in arm["runs"]:
        at = ((run.get("feeds") or {}).get("Cell") or {}).get("wrapped_at")
        if at is not None:
            print(arm["id"], "run", run["run"], "at", at, "inserts")' "$1") || die "$1 could not be read"
    [ -z "$cu_wrapped" ] || die "the cell's feed wrapped in $1 ($cu_wrapped): a cell of more than CELL_ROWS=$CELL_ROWS rows is needed"
}

# every node restarted, so every row starts from its archives, and waited for: every member up with
# the control group's three voters, then a settle for its leaders to move. Given a file, the restart is
# timed into it (O149): when it was asked, when `restart` returned, when a poll a second first found
# every member up, and when the settle ended, each in unix seconds
restart_settled() {
    rs_out=${1:-}
    echo "== $(date -u +%FT%TZ) restarting the cluster"
    rs_asked=$(date +%s.%N)
    m23_cmd restart -i "$LAB/inventories/m23.yml" || die "the cluster did not restart"
    rs_returned=$(date +%s.%N)
    rs_tries=0
    until m23_cmd status -i "$LAB/inventories/m23.yml" 2>/dev/null | grep -Eq 'voters 3 +learners [0-9]+ +up 3 '; do
        rs_tries=$((rs_tries + 1)); [ $rs_tries -lt 300 ] || die "the cluster was not up five minutes after its restart"
        sleep 1
    done
    rs_up=$(date +%s.%N)
    sleep $SETTLE
    if [ -n "$rs_out" ]; then
        printf 'asked %s\nreturned %s\nup %s\nsettled %s\n' "$rs_asked" "$rs_returned" "$rs_up" "$(date +%s.%N)" > "$rs_out"
    fi
}

# a node process's cpu so far on a host, in clock ticks, beside the ticks a second and the time
node_ticks() {
    on "$1" 'pid=$(pgrep -f "[x]16-node" | head -1); [ -n "$pid" ] || exit 1
        set -- $(cut -d" " -f14,15 "/proc/$pid/stat"); echo "$(( $1 + $2 )) $(getconf CLK_TCK) $(date +%s)"'
}

# every node's cpu with the cluster up and nothing driving it, over IDLE_SECS, one line a host of
# its cores busy, which a scan's cpu a partition is read above: the background no capture has
idle_sample() {
    is_out=$1
    mkdir -p "$(dirname "$is_out")"
    echo "== $(date -u +%FT%TZ) sampling the idle cluster ${IDLE_SECS}s"
    for is_host in $HOSTS; do node_ticks "$is_host" > "$LAB/run/idle-$is_host.before" || die "no node on $is_host"; done
    sleep "$IDLE_SECS"
    for is_host in $HOSTS; do node_ticks "$is_host" > "$LAB/run/idle-$is_host.after" || die "no node on $is_host"; done
    : > "$is_out"
    for is_host in $HOSTS; do
        read -r is_t0 is_hz is_s0 < "$LAB/run/idle-$is_host.before"
        read -r is_t1 _ is_s1 < "$LAB/run/idle-$is_host.after"
        echo "$is_host $is_t0 $is_t1 $is_hz $is_s0 $is_s1" | awk '{printf "%s %.4f %d\n", $1, ($3 - $2) / $4 / ($6 - $5), $6 - $5}' >> "$is_out"
    done
    cat "$is_out"
}

# one node restarted under load and timed to caught up by shoaladm's own rule (O149): `reconfigure --force`
# restarts its unit and waits until the node itself has every shard and group up, admits writes, lags its
# leaders by nothing and installs no snapshot. Every line it prints is kept with the unix second it came at,
# then its exit status
restart_one() {
    ro_node=$1; ro_out=$2
    echo "asked $(date +%s.%N)" > "$ro_out"
    { m23_cmd reconfigure -i "$LAB/inventories/m23.yml" --force "$ro_node" 2>&1; echo "exit $?"; } | while IFS= read -r ro_line; do
        case $ro_line in
            "exit "*) echo "$ro_line" ;;
            *) echo "line $(date +%s.%N) $ro_line" ;;
        esac
    done >> "$ro_out"
    echo "done $(date +%s.%N)" >> "$ro_out"
}

# the side cluster taken down, whichever way a round ends
teardown() {
    [ -n "${CURRENT:-}" ] || return 0
    echo "== $(date -u +%FT%TZ) destroying the cluster"
    case $CURRENT in
        o151mix) mixed_cmd destroy -i "$LAB/inventories/o151mix.yml" --yes ;;
        *) m23_cmd destroy -i "$LAB/inventories/m23.yml" --yes ;;
    esac
    CURRENT=
    # the null device a side's WAL was on goes with its cluster (X44)
    waldev_clean
}

# the cluster bootstrapped fresh from an inventory
bootstrap() {
    bs_segment=${1:-${SEGMENT:-}}
    # the hosts as the round's side has them (X44): its drives' polled queues, and the null device its WAL is on
    poll_want "${POLL:-0}"
    if [ "${WALDEV:-}" = null ]; then waldev_setup; elif [ -n "${WALDEV:-}" ]; then die "WALDEV names $WALDEV, not null"; fi
    inventory "$bs_segment" "$LAB/inventories/m23.yml"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) bootstrapping the cluster${bs_segment:+, its segments $bs_segment}"
    CURRENT=m23
    m23_cmd bootstrap -i "$LAB/inventories/m23.yml" || die "the cluster did not bootstrap"
}

# the side node's environment on every host, from NODE_ENV, in a drop-in its unit reads at its next
# start; nothing when NODE_ENV names nothing
node_env_set() {
    [ -n "$NODE_ENV" ] || return 0
    # the run directory `start` makes, which a chain calling `run` itself has not
    mkdir -p "$LAB/run"
    : > "$LAB/run/m23-env.conf"
    echo "[Service]" >> "$LAB/run/m23-env.conf"
    for ne_pair in $NODE_ENV; do
        case $ne_pair in *=*) ;; *) die "NODE_ENV holds $ne_pair, not KEY=value" ;; esac
        echo "Environment=$ne_pair" >> "$LAB/run/m23-env.conf"
    done
    for ne_host in $HOSTS; do
        if [ "$ne_host" = europa ]; then
            sudo mkdir -p "$NODE_DROPIN" && sudo cp "$LAB/run/m23-env.conf" "$NODE_DROPIN/m23-env.conf" && sudo systemctl daemon-reload
        else
            ssh -o BatchMode=yes "$ne_host" "sudo mkdir -p $NODE_DROPIN && sudo tee $NODE_DROPIN/m23-env.conf > /dev/null && sudo systemctl daemon-reload" < "$LAB/run/m23-env.conf"
        fi || die "$ne_host's drop-in could not be written"
    done
    NODE_ENV_SET=1
    changed "every host: $NODE_DROPIN/m23-env.conf with $NODE_ENV"
}

# the drop-in gone from every host, whichever way a round ends
node_env_gone() {
    [ -n "${NODE_ENV_SET:-}" ] || return 0
    for ne_host in $HOSTS; do
        on "$ne_host" "sudo rm -rf $NODE_DROPIN && sudo systemctl daemon-reload"
    done
    NODE_ENV_SET=
    changed "every host: $NODE_DROPIN removed"
}

# what each host's running node runs its allocator and Shoal with, its own environment from /proc,
# beside a capture: NODE_ENV's and its unit's own (item 353's purge delay)
node_env_read() {
    for ne_host in $HOSTS; do
        echo "$ne_host $(on "$ne_host" 'pid=$(pgrep -f "[x]16-node" | head -1); sudo cat /proc/$pid/environ | tr "\0" "\n" | grep -E "^MIMALLOC_|^SHOAL_" | tr "\n" " "')"
    done >> "$1"
}

# a round: its cluster bootstrapped fresh, the cell beside a scan of Big and each table scanned
# alone, then beside a scan of Keyword, and the cluster destroyed
scan_round() {
    sr_round=$1
    sr_prefix=m23-r$sr_round
    for sr_which in load big keyword ${CPU_SAMPLE:+cpu}; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$sr_prefix-$sr_which" ] \
            && die "$LAB/captures/$sr_prefix-$sr_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    # the side node's environment, from its first start (NODE_ENV)
    node_env_set
    bootstrap
    # item 353's run: the NIC's interrupt off the shards' cpus on this round's Zen1 hosts, and every
    # host's cpus sampled from here to the teardown, three hours at most
    if nic_round "$sr_round"; then nic_move; fi
    if [ -n "${CPU_SAMPLE:-}" ]; then
        mkdir -p "$LAB/captures/$sr_prefix-cpu"
        if nic_round "$sr_round"; then echo "moved to $NIC_CPU" > "$LAB/captures/$sr_prefix-cpu/nic.txt"; else echo "as it was" > "$LAB/captures/$sr_prefix-cpu/nic.txt"; fi
        cpu_samplers_start "$LAB/captures/$sr_prefix-cpu" $(($(date +%s) + 10800))
    fi
    capture "$sr_prefix-load" "$LOAD" "$PRELOAD"
    restart_settled
    node_env_read "$LAB/captures/$sr_prefix-env.txt"
    capture "$sr_prefix-big" "$COMMON $TIMES $BIG" "$PRELOAD"
    restart_settled
    node_env_read "$LAB/captures/$sr_prefix-env.txt"
    capture "$sr_prefix-keyword" "$COMMON $TIMES $KEYWORD" "$PRELOAD"
    if [ -n "${CPU_SAMPLE:-}" ]; then
        samplers_stop
        gzip -f "$LAB/captures/$sr_prefix-cpu"/samples-*.log
    fi
    teardown
    node_env_gone
    nic_restore
}

# every node's resident set, anonymous and file-backed, and its anonymous huge pages, one line a host
# appended to a file under a label: what O157's huge pages and O158's queues hold of a node's floor
node_rss() {
    nr_out=$1; nr_when=$2
    for nr_host in $HOSTS; do
        echo "$nr_when $nr_host $(on "$nr_host" 'pid=$(pgrep -f "[x]16-node" | head -1); [ -n "$pid" ] || exit 1
            awk "/^VmRSS|^RssAnon|^RssFile/ {printf \"%s%s \", \$1, \$2}" /proc/$pid/status
            sudo awk "/^AnonHugePages/ {printf \"AnonHugePages:%s\", \$2}" /proc/$pid/smaps_rollup')"
    done >> "$nr_out"
}

# every thread of every host's side node, a line each appended to a file under a label: its id, name and cpus, its
# run and run-queue wait in ns and its time slices (`schedstat`), and its voluntary and involuntary switches, the
# time read first on each host. Read at a capture's start and end, so each shard's time runnable off its cpu, and
# where its io_uring workers ran, are read over the capture (O147's A/B, F139)
node_threads() {
    nt_out=$1; nt_when=$2; nt_node=${3:-x16-node}
    nt_first=$(echo "$nt_node" | cut -c1); nt_rest=$(echo "$nt_node" | cut -c2-)
    for nt_host in $HOSTS; do
        # the node by its program serving, never a shell or a bench whose command line names it
        on "$nt_host" 'pid=$(pgrep -f "['"$nt_first"']'"$nt_rest"' serve" | head -1); [ -n "$pid" ] || exit 0
            now=$(date +%s.%N)
            for task in /proc/$pid/task/*; do
                read -r run wait slices < "$task/schedstat" 2>/dev/null || continue
                comm=$(tr " " "_" < "$task/comm" 2>/dev/null) || continue
                awk -v pre="'"$nt_when $nt_host"' $now ${task##*/} $comm" -v run="$run" -v wait="$wait" -v slices="$slices" \
                    "/^Cpus_allowed_list/ {cpus=\$2} /^voluntary_ctxt_switches/ {vol=\$2} /^nonvoluntary_ctxt_switches/ {inv=\$2}
                     END {print pre, cpus, run, wait, slices, vol, inv}" "$task/status" 2>/dev/null
            done'
    done >> "$nt_out"
}

# a side-round of the cell alone: its side's build and environment, the cluster bootstrapped fresh,
# the cell's rows preloaded, its arms run with every member sampled each second, its nodes' memory
# read at ready, loaded and at rest, and the cluster destroyed
cell_round() {
    ce_round=$1; ce_side=$2
    ce_prefix=cell-r$ce_round-$ce_side
    for ce_which in load cell restart mem; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$ce_prefix-$ce_which" ] \
            && die "$LAB/captures/$ce_prefix-$ce_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    case $ce_side in
        A) BUILD=$AB_A; NODE_ENV=$AB_A_ENV; WAL_MODE=$AB_A_WAL; SEGMENT=$AB_A_SEGMENT; IOWQ=$AB_A_IOWQ; POLL=$AB_A_POLL; WALDEV=$AB_A_WALDEV; SCANS=${AB_A_SCANS:-$RUN_SCANS}; LEVELS=${AB_A_LEVELS:-$RUN_LEVELS} ;;
        B) BUILD=$AB_B; NODE_ENV=$AB_B_ENV; WAL_MODE=$AB_B_WAL; SEGMENT=$AB_B_SEGMENT; IOWQ=$AB_B_IOWQ; POLL=$AB_B_POLL; WALDEV=$AB_B_WALDEV; SCANS=${AB_B_SCANS:-$RUN_SCANS}; LEVELS=${AB_B_LEVELS:-$RUN_LEVELS} ;;
        C) BUILD=$AB_C; NODE_ENV=$AB_C_ENV; WAL_MODE=$AB_C_WAL; SEGMENT=$AB_C_SEGMENT; IOWQ=$AB_C_IOWQ; POLL=$AB_C_POLL; WALDEV=$AB_C_WALDEV; SCANS=${AB_C_SCANS:-$RUN_SCANS}; LEVELS=${AB_C_LEVELS:-$RUN_LEVELS} ;;
        *) die "AB_ORDER names $ce_side, not A, B or C" ;;
    esac
    build_ok
    ce_secs=$CELL_SECS; ce_warm=100; ce_rest=$CELL_REST
    if [ -n "${QUICK:-}" ]; then ce_secs=15; ce_warm=5; ce_rest=5; fi
    ce_dir=$LAB/captures/$ce_prefix-mem
    mkdir -p "$ce_dir"
    echo "side $ce_side: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/x16-node" | cut -c1-16); env [$NODE_ENV]; wal [${WAL_MODE:-buffered}]; segment [${SEGMENT:-default}]; iowq [${IOWQ:-default}]; poll [${POLL:-none}]; waldev [${WALDEV:-with the archives}]; scans [${SCANS:-the product's defaults}]; levels [${LEVELS:-the product's defaults}]" > "$ce_dir/side.txt"
    node_env_set
    # the round's start, from which its nodes' journals are read (O222)
    ce_since=$(date -u '+%Y-%m-%d %H:%M:%S UTC')
    bootstrap
    dev_snap "$ce_dir/devices.txt" start
    node_env_read "$ce_dir/env.txt"
    node_rss "$ce_dir/rss.txt" ready
    capture "$ce_prefix-load" "$CELL_LOAD" "$CELL_PRELOAD"
    # a watch whose poll fails exits, as one may while a kill arm's victim is down (O149), so it is started
    # again; the reports read the views one after another however many watches printed them
    ( while :; do m23_cmd stats -i "$LAB/inventories/m23.yml" --json --watch 1; sleep 1; done ) \
        > "$ce_dir/stats.json" 2> "$ce_dir/stats.err" &
    ce_stats=$!
    # a WAL mode's A/B reads every host's whole NVMe each second, which alone counts its flushes (F138), as an
    # A/B of the hosts' drives or of the WAL's device does (X44)
    if [ -n "$AB_A_WAL$AB_B_WAL" ] || hosts_moved; then
        samplers_start "$ce_dir" $(($(date +%s) + 1800)) "$SAMPLER_CPU"
    fi
    dev_snap "$ce_dir/devices.txt" capture
    # O195's trace of every node's returns to the kernel through the cell's arms, and O222's of its huge pages
    [ -n "$ALLOCTRACE" ] && alloctrace_start "$ce_dir"
    [ -n "$FAULTTRACE" ] && faulttrace_start "$ce_dir"
    capture "$ce_prefix-cell" "--preloaded --yes-events --workloads $CELL_ARMS --bundles 1 --tables Cell:1 --on-exhaust wrap --duration $ce_secs --warmup $ce_warm --runs 1 $(rates_for "$CELL_ARMS")" "$CELL_PRELOAD"
    # and hyperion restarted under the cell, timed to caught up (O149)
    if [ -n "$CELL_RESTART" ]; then
        ce_rsecs=$RESTART_SECS; ce_at=$RESTART_AT
        if [ -n "${QUICK:-}" ]; then ce_rsecs=40; ce_at=10; fi
        # the restart a while after the capture starts: its preload's checks and connections, then its warm-up
        ( sleep $((ce_warm + ce_at + 10)); restart_one hyperion "$ce_dir/restart.txt" ) &
        ce_restarter=$!
        capture "$ce_prefix-restart" "--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap --duration $ce_rsecs --warmup $ce_warm --runs 1" "$CELL_PRELOAD"
        wait "$ce_restarter"
        grep -q '^exit 0$' "$ce_dir/restart.txt" || die "hyperion's restart under the cell did not catch up: $ce_dir/restart.txt"
    fi
    kill_tree "$ce_stats"
    alloctrace_stop
    faulttrace_stop
    # every host's free huge pages again, and its slow hand-off steps from its journal, before the cluster goes (O222)
    if [ -n "$FAULTTRACE" ]; then
        host_mm "$ce_dir/hosts-mm.txt" end
        steps_collect "$ce_dir" "$ce_since"
    fi
    dev_snap "$ce_dir/devices.txt" end
    kernel_clean "$ce_prefix"
    if [ -n "$AB_A_WAL$AB_B_WAL" ] || hosts_moved; then
        samplers_stop
        gzip -f "$ce_dir"/samples-*.log
    fi
    node_rss "$ce_dir/rss.txt" loaded
    sleep "$ce_rest"
    node_rss "$ce_dir/rss.txt" rest
    teardown
    node_env_gone
}

# a control round: its cluster left as a scan round leaves it by its Big capture, then the cell alone
# where the round's Keyword capture would scan, as long as one of its arms, and the cluster destroyed
control_round() {
    cl_round=$1
    cl_prefix=m23-control-r$cl_round
    for cl_which in load big cell; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$cl_prefix-$cl_which" ] \
            && die "$LAB/captures/$cl_prefix-$cl_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    # the side node's environment, as a scan round's (NODE_ENV)
    node_env_set
    bootstrap
    capture "$cl_prefix-load" "$LOAD" "$PRELOAD"
    restart_settled
    node_env_read "$LAB/captures/$cl_prefix-env.txt"
    capture "$cl_prefix-big" "$COMMON $TIMES $BIG" "$PRELOAD"
    restart_settled
    node_env_read "$LAB/captures/$cl_prefix-env.txt"
    capture "$cl_prefix-cell" "$CONTROL" "$PRELOAD"
    teardown
    node_env_gone
}

# the churn at one segment size: Big loaded and scanned alone, an hour of inserts and overwrites into
# it, a restart, and Big scanned alone again
churn_round() {
    cr_segment=$1
    cr_prefix=m23-churn-$(echo "$cr_segment" | tr 'A-Z' 'a-z')
    for cr_which in load scan churn afterchurn; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$cr_prefix-$cr_which" ] \
            && die "$LAB/captures/$cr_prefix-$cr_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    bootstrap "$cr_segment"
    capture "$cr_prefix-load" "$LOAD" "$CHURN_LOAD_PRELOAD"
    restart_settled
    # each scan alone beside its cluster's idle cpu, sampled after the same restart and settle
    idle_sample "$LAB/captures/$cr_prefix-idle/idle.txt"
    capture "$cr_prefix-scan" "$SCAN_ALONE" "$CHURN_LOAD_PRELOAD"
    capture "$cr_prefix-churn" "$CHURN" "$CHURN_PRELOAD" "$CHURN_DATASET"
    restart_settled
    idle_sample "$LAB/captures/$cr_prefix-afteridle/idle.txt"
    capture "$cr_prefix-afterchurn" "$SCAN_ALONE" "$CHURN_LOAD_PRELOAD"
    teardown
}

# a process and every process under it, deepest first, so a backgrounded function's program goes
# with the shell it ran in
kill_tree() {
    for kt_child in $(pgrep -P "$1"); do kill_tree "$kt_child"; done
    kill "$1" 2>/dev/null
}

# the per-second sampler started on every host into a directory, each ending at a deadline or
# once its output closes, pinned to a cpu where one is named (item 359's run pins it clear of every
# shard; item 351's ran it unpinned); SAMPLERS keeps the local processes that carry them
samplers_start() {
    sa_dir=$1; sa_deadline=$2; sa_cpu=${3:-}
    mkdir -p "$sa_dir"
    SAMPLERS=""
    # the command each host runs the sampler under: taskset where a cpu is named
    if [ -n "$sa_cpu" ]; then sa_pin="taskset -c $sa_cpu"; else sa_pin=""; fi
    for sa_host in $HOSTS; do
        if [ "$sa_host" = europa ]; then
            $sa_pin sh "$SAMPLER" "$sa_deadline" > "$sa_dir/samples-$sa_host.log" &
        else
            # shellcheck disable=SC2086
            ssh -o BatchMode=yes "$sa_host" $sa_pin sh -s -- "$sa_deadline" < "$SAMPLER" > "$sa_dir/samples-$sa_host.log" &
        fi
        SAMPLERS="$SAMPLERS $!"
    done
}

# every sampler stopped: closing a remote one's ssh closes its output, and its next line ends it
samplers_stop() {
    for sp_pid in $SAMPLERS; do kill_tree "$sp_pid"; done
    for sp_pid in $SAMPLERS; do wait "$sp_pid" 2>/dev/null; done
    SAMPLERS=""
}

# O195's tracer started on every host's node, pinned to SAMPLER_CPU, into a directory: every thread of the node
# counted, on any cpu, its output each host's bursts-<host>.trace; ALLOCTRACERS keeps the local processes that carry
# them, which alloctrace_stop ends
alloctrace_start() {
    at_dir=$1
    mkdir -p "$at_dir"
    ALLOCTRACERS=""
    for at_host in $HOSTS; do
        # the node by its program serving, never a shell or a bench whose command line names it
        at_pid=$(on "$at_host" 'pgrep -f "[x]16-node serve" | head -1')
        [ -n "$at_pid" ] || die "no node on $at_host for the allocator's trace"
        if [ "$at_host" = europa ]; then
            sudo -n taskset -c "$SAMPLER_CPU" bpftrace -q --no-warnings "$ALLOCTRACE_BT" "$at_pid" 4294967295 3600 20 \
                > "$at_dir/bursts-$at_host.trace" 2>&1 &
        else
            scp -q "$ALLOCTRACE_BT" "$at_host:/tmp/o195-bursts.bt" || die "the allocator's trace did not copy to $at_host"
            ssh -o BatchMode=yes "$at_host" "sudo -n taskset -c $SAMPLER_CPU bpftrace -q --no-warnings /tmp/o195-bursts.bt \
                $at_pid 4294967295 3600 20" > "$at_dir/bursts-$at_host.trace" 2>&1 &
        fi
        ALLOCTRACERS="$ALLOCTRACERS $!"
        # and O219's price tracer beside it, its probes on the node's own program as the host's kernel names it
        if [ -n "$PRICETRACE" ]; then
            at_exe=$(on "$at_host" "sudo -n readlink /proc/$at_pid/exe")
            [ -n "$at_exe" ] || die "no program for the node on $at_host for the price's trace"
            if [ "$at_host" = europa ]; then
                sudo -n taskset -c "$SAMPLER_CPU" bpftrace -q --no-warnings "$PRICETRACE_BT" "$at_pid" 4294967295 3600 20 \
                    "$at_exe" > "$at_dir/price-$at_host.trace" 2>&1 &
            else
                scp -q "$PRICETRACE_BT" "$at_host:/tmp/o219-price.bt" || die "the price's trace did not copy to $at_host"
                ssh -o BatchMode=yes "$at_host" "sudo -n taskset -c $SAMPLER_CPU bpftrace -q --no-warnings /tmp/o219-price.bt \
                    $at_pid 4294967295 3600 20 $at_exe" > "$at_dir/price-$at_host.trace" 2>&1 &
            fi
            ALLOCTRACERS="$ALLOCTRACERS $!"
        fi
    done
    # every tracer's probes attached before the capture starts
    sleep 10
}

# O222's tracer started on every host's node, pinned to SAMPLER_CPU, into a directory, and every host's free huge pages
# written there first; FAULTTRACERS keeps the local processes that carry the traces, which faulttrace_stop ends
faulttrace_start() {
    ft_dir=$1
    mkdir -p "$ft_dir"
    host_mm "$ft_dir/hosts-mm.txt" start
    FAULTTRACERS=""
    for ft_host in $HOSTS; do
        # the node by its program serving, never a shell or a bench whose command line names it
        ft_pid=$(on "$ft_host" 'pgrep -f "[x]16-node serve" | head -1')
        [ -n "$ft_pid" ] || die "no node on $ft_host for the faults' trace"
        if [ "$ft_host" = europa ]; then
            sudo -n taskset -c "$SAMPLER_CPU" bpftrace -q --no-warnings "$FAULTTRACE_BT" "$ft_pid" 3600 \
                > "$ft_dir/faults-$ft_host.trace" 2>&1 &
        else
            scp -q "$FAULTTRACE_BT" "$ft_host:/tmp/o222-faults.bt" || die "the faults' trace did not copy to $ft_host"
            ssh -o BatchMode=yes "$ft_host" "sudo -n taskset -c $SAMPLER_CPU bpftrace -q --no-warnings /tmp/o222-faults.bt \
                $ft_pid 3600" > "$ft_dir/faults-$ft_host.trace" 2>&1 &
        fi
        FAULTTRACERS="$FAULTTRACERS $!"
    done
    # every tracer's probes attached before the capture starts
    sleep 10
}

# every host's tracer of O222 ended, its script removed from the host; loudly and never fatal, since a trap runs it.
# It stops every bpftrace on a host, as alloctrace_stop does, so the two end together
faulttrace_stop() {
    [ -n "$FAULTTRACE" ] || return 0
    [ -n "$FAULTTRACERS" ] || return 0
    for fs_host in $HOSTS; do
        on "$fs_host" 'sudo -n pkill -INT -x bpftrace; rm -f /tmp/o222-faults.bt' || echo "the faults' trace on $fs_host did not stop" >&2
    done
    for fs_pid in $FAULTTRACERS; do wait "$fs_pid" 2>/dev/null; done
    FAULTTRACERS=""
}

# every host's free 2 MiB blocks (buddyinfo's Normal zone, orders 0 to 10) and its THP, compaction and reclaim
# counters, appended to a file under a label (O222)
host_mm() {
    for hm_host in $HOSTS; do
        echo "== $hm_host $2 $(date -u +%FT%TZ)"
        on "$hm_host" "grep -E 'Normal' /proc/buddyinfo; grep -E '^(thp_fault_alloc|thp_fault_fallback|compact_stall|compact_fail|compact_success|allocstall_normal) ' /proc/vmstat"
    done >> "$1"
}

# every host's O222STEP lines since a time, from its journal, into a directory; a host that logged none writes an
# empty file (O222)
steps_collect() {
    for sc_host in $HOSTS; do
        on "$sc_host" "sudo -n journalctl --since '$2' --no-pager -o cat | grep -F O222STEP" > "$1/steps-$sc_host.txt" || true
    done
}

# every host's tracer of O195 ended, its script removed from the host; loudly and never fatal, since a trap runs it
alloctrace_stop() {
    [ -n "$ALLOCTRACE" ] || return 0
    for as_host in $HOSTS; do
        on "$as_host" 'sudo -n pkill -INT -x bpftrace; rm -f /tmp/o195-bursts.bt /tmp/o219-price.bt' || echo "the allocator's trace on $as_host did not stop" >&2
    done
    for as_pid in $ALLOCTRACERS; do wait "$as_pid" 2>/dev/null; done
    ALLOCTRACERS=""
}

# item 353's sampler started on every host, pinned to SAMPLER_CPU, into a directory, each ending at
# a deadline or once its output closes; it joins SAMPLERS, which samplers_stop ends
cpu_samplers_start() {
    cs_dir=$1; cs_deadline=$2
    mkdir -p "$cs_dir"
    for cs_host in $HOSTS; do
        if [ "$cs_host" = europa ]; then
            taskset -c "$SAMPLER_CPU" sh "$CPU_SAMPLER" "$cs_deadline" > "$cs_dir/samples-$cs_host.log" &
        else
            ssh -o BatchMode=yes "$cs_host" taskset -c "$SAMPLER_CPU" sh -s -- "$cs_deadline" < "$CPU_SAMPLER" \
                > "$cs_dir/samples-$cs_host.log" &
        fi
        SAMPLERS="$SAMPLERS $!"
    done
}

# whether a round is one whose NIC interrupts move off the shards' cpus
nic_round() {
    case " $NIC_ROUNDS " in *" $1 "*) return 0 ;; esac
    return 1
}

# the interrupt of the NIC a host reaches europa by: a single queue's on the Zen1 hosts
nic_irq() {
    on "$1" 'dev=$(ip -o route get 172.16.2.10 | sed -n "s/.* dev \([^ ]*\).*/\1/p")
        [ -n "$dev" ] || exit 1
        grep -E " $dev\$" /proc/interrupts | head -n 1 | cut -d: -f1 | tr -d " "'
}

# every Zen1 host's NIC interrupt moved to NIC_CPU, once no shard of its node runs there, each move
# recorded and kept under $LAB so nic_restore puts it back however the run ends
nic_move() {
    for nm_host in $NIC_HOSTS; do
        # a move an earlier run never put back would be recorded as the host's own setting
        [ ! -e "$LAB/nic-$nm_host" ] || die "$LAB/nic-$nm_host holds a move never put back: put it back by hand first"
        nm_irq=$(nic_irq "$nm_host")
        [ -n "$nm_irq" ] || die "no NIC interrupt found on $nm_host"
        # a shard's thread (glommio's unnamed-N) on the cpu would take every interrupt this moves
        nm_on=$(on "$nm_host" "pid=\$(pgrep -f '[x]16-node' | head -n 1); [ -n \"\$pid\" ] || exit 0
            ps -L -o psr=,comm= -p \$pid | awk '\$1 == $NIC_CPU && \$2 ~ /^unnamed-/' | head -n 3")
        [ -z "$nm_on" ] || die "$nm_host's node runs a shard on cpu $NIC_CPU: $nm_on"
        nm_was=$(on "$nm_host" "cat /proc/irq/$nm_irq/smp_affinity_list /proc/irq/$nm_irq/effective_affinity_list | tr '\n' ' '")
        # kept before the write, so a write that fails half way is still put back
        echo "$nm_irq $nm_was" > "$LAB/nic-$nm_host"
        on "$nm_host" "echo $NIC_CPU | sudo tee /proc/irq/$nm_irq/smp_affinity_list > /dev/null" \
            || die "$nm_host refused to move interrupt $nm_irq"
        nm_now=$(on "$nm_host" "cat /proc/irq/$nm_irq/effective_affinity_list")
        changed "$nm_host: interrupt $nm_irq, its NIC's, moved to cpu $NIC_CPU (list and effective were $nm_was; effective now $nm_now)"
        [ "$nm_now" = "$NIC_CPU" ] || die "$nm_host's interrupt $nm_irq went to cpu $nm_now, not $NIC_CPU"
    done
}

# every NIC interrupt nic_move moved put back as it was: its old effective cpu first, then its old
# list, which keeps that cpu since it lies inside the list; said loudly, never fatal, since a trap
# runs it
nic_restore() {
    for nr_host in $NIC_HOSTS; do
        [ -s "$LAB/nic-$nr_host" ] || continue
        read -r nr_irq nr_list nr_eff < "$LAB/nic-$nr_host"
        on "$nr_host" "echo $nr_eff | sudo tee /proc/irq/$nr_irq/smp_affinity_list > /dev/null; \
            echo $nr_list | sudo tee /proc/irq/$nr_irq/smp_affinity_list > /dev/null"
        nr_now=$(on "$nr_host" "cat /proc/irq/$nr_irq/smp_affinity_list /proc/irq/$nr_irq/effective_affinity_list | tr '\n' ' '")
        changed "$nr_host: interrupt $nr_irq put back, list and effective now $nr_now(were $nr_list $nr_eff)"
        if [ "$nr_now" = "$nr_list $nr_eff " ]; then
            rm -f "$LAB/nic-$nr_host"
        else
            echo "m23-lab: $nr_host's interrupt $nr_irq reads $nr_now, not $nr_list $nr_eff: put it back by hand" >&2
        fi
    done
}

# ---------------------------------------------------------------------------------------------
# X44: a side's drives' polled queues, and the null device its WAL is on

# whether the run moves any drive's polled queues
poll_run() {
    [ -n "$AB_A_POLL$AB_B_POLL$AB_C_POLL$POLL" ]
}

# whether the run moves any host for a side, its drives or its WAL's device
hosts_moved() {
    poll_run || [ -n "$AB_A_WALDEV$AB_B_WALDEV$AB_C_WALDEV$WALDEV" ]
}

# the polled queues a host's drive has as the run left it, or `host` while the run has not moved it
poll_state() {
    if [ -s "$LAB/poll-$1" ]; then cat "$LAB/poll-$1"; else echo host; fi
}

# the drive under a host's tables, a whole disk's name, from the mount its roots are under
root_drive() {
    on "$1" "lsblk -s -n -o NAME,TYPE \"\$(findmnt -n -o SOURCE $2)\" | awk '\$2 == \"disk\" { gsub(/[^a-z0-9]/, \"\", \$1); print \$1 }'"
}

# a host booted again and waited for: its next boot answering ssh and done starting, ten minutes at most
reboot_host() {
    rb_host=$1
    rb_was=$(on "$rb_host" "cat /proc/sys/kernel/random/boot_id")
    [ -n "$rb_was" ] || die "$rb_host gave no boot id"
    # a timer of systemd's own, so the ssh that asks for the reboot returns before it
    on "$rb_host" "sudo -n systemd-run --quiet --on-active=3 systemctl reboot" || die "$rb_host refused its reboot"
    changed "$rb_host: rebooted"
    rb_tries=0
    while :; do
        sleep 10
        rb_now=$(ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2 "$rb_host" \
            "cat /proc/sys/kernel/random/boot_id" 2>/dev/null) || rb_now=""
        if [ -n "$rb_now" ] && [ "$rb_now" != "$rb_was" ]; then break; fi
        rb_tries=$((rb_tries + 1))
        [ "$rb_tries" -lt 60 ] || die "$rb_host did not come back within ten minutes of its reboot"
    done
    # its boot done, so nothing it starts at boot starts under the hold
    on "$rb_host" "timeout 300 systemctl is-system-running --wait > /dev/null 2>&1; true"
}

# a Zen1 host booted again with n polled queues on its NVMe drive, 0 for none, every boot of the run on the
# kernel the host ran at the run's start (a drive takes poll queues up only when its driver probes it, which
# for a root's drive is at boot), checked and held again
poll_boot() {
    pb_host=$1; pb_n=$2
    if [ ! -s "$LAB/kernel-$pb_host" ]; then
        if [ -n "$RUN_KERNEL" ]; then echo "$RUN_KERNEL"; else on "$pb_host" "uname -r"; fi > "$LAB/kernel-$pb_host"
    fi
    pb_kver=$(cat "$LAB/kernel-$pb_host")
    # the run's boot entry, that kernel under GRUB's advanced submenu: a host with a newer kernel installed
    # would boot that one by its own default
    pb_entry=$(on "$pb_host" "sub=\$(sudo -n grep -m 1 -oE 'gnulinux-advanced-[0-9a-f-]+' /boot/grub/grub.cfg); \
        ent=\$(sudo -n grep -m 1 -oE 'gnulinux-$pb_kver-advanced-[0-9a-f-]+' /boot/grub/grub.cfg); \
        [ -n \"\$sub\" ] && [ -n \"\$ent\" ] && echo \"\$sub>\$ent\"")
    [ -n "$pb_entry" ] || die "$pb_host's GRUB names no entry for its kernel $pb_kver"
    # kept before anything is written, pending until the boot is checked, so a run that dies on the way still
    # boots the host back
    echo "$pb_n pending" > "$LAB/poll-$pb_host"
    if [ "$pb_n" -gt 0 ]; then pb_cmdline="GRUB_CMDLINE_LINUX=\"\$GRUB_CMDLINE_LINUX nvme.poll_queues=$pb_n\""; else pb_cmdline=""; fi
    printf '# X44 (m23-lab.sh): every boot of the run on the kernel it began on, and its drive'"'"'s poll queues\nGRUB_DEFAULT="%s"\n%s\n' \
        "$pb_entry" "$pb_cmdline" \
        | ssh -o BatchMode=yes "$pb_host" "sudo -n tee $POLL_GRUB > /dev/null && sudo -n update-grub > /dev/null 2>&1" \
        || die "$pb_host's $POLL_GRUB could not be written, or update-grub failed"
    # the default GRUB boots with no one-time entry asked, never the line that takes one
    pb_default=$(on "$pb_host" "sudo -n grep -E '^ *set default=' /boot/grub/grub.cfg | grep -v next_entry | head -n 1")
    case $pb_default in *"$pb_entry"*) ;; *) die "$pb_host's grub.cfg says $pb_default, not $pb_entry" ;; esac
    changed "$pb_host: $POLL_GRUB written, every boot on $pb_kver at nvme.poll_queues=$pb_n; update-grub"
    reboot_host "$pb_host"
    # what the boot took: its kernel, the driver's queues by type, and whether the drive and the volume its
    # tables are on poll
    pb_got=$(on "$pb_host" "uname -r")
    [ "$pb_got" = "$pb_kver" ] || die "$pb_host booted $pb_got, not $pb_kver"
    pb_param=$(on "$pb_host" "cat /sys/module/nvme/parameters/poll_queues")
    [ "$pb_param" = "$pb_n" ] || die "$pb_host's nvme poll_queues reads $pb_param, not $pb_n"
    pb_split=$(on "$pb_host" "sudo -n journalctl -k -b --no-pager | grep -oE 'nvme[0-9]+: [0-9]+/[0-9]+/[0-9]+ default/read/poll queues' | tail -n 1")
    pb_disk=$(root_drive "$pb_host" /xfs)
    pb_dm=$(on "$pb_host" "basename \"\$(readlink -f \"\$(findmnt -n -o SOURCE /xfs)\")\"")
    pb_drive_poll=$(on "$pb_host" "cat /sys/block/$pb_disk/queue/io_poll")
    pb_dm_poll=$(on "$pb_host" "cat /sys/block/$pb_dm/queue/io_poll")
    changed "$pb_host: booted $pb_got at nvme.poll_queues=$pb_n: ${pb_split:-no queue line in its kernel log}; io_poll $pb_disk $pb_drive_poll, $pb_dm (/xfs) $pb_dm_poll"
    pb_default_q=$(echo "$pb_split" | sed -n 's/.*: \([0-9]*\)\/[0-9]*\/[0-9]* .*/\1/p')
    pb_poll_q=$(echo "$pb_split" | sed -n 's/.*: [0-9]*\/[0-9]*\/\([0-9]*\) .*/\1/p')
    [ -n "$pb_default_q" ] || die "$pb_host's kernel log says nothing of its drive's queues"
    if [ "$pb_n" -eq 0 ]; then
        [ "$pb_poll_q" = 0 ] && [ "$pb_drive_poll" = 0 ] && [ "$pb_dm_poll" = 0 ] \
            || die "$pb_host polls with no poll queues asked: $pb_split, io_poll $pb_drive_poll $pb_dm_poll"
        # the interrupt-driven queues the drive keeps with none polled, which a polled boot is held to
        [ -s "$LAB/queues-$pb_host" ] || echo "$pb_default_q" > "$LAB/queues-$pb_host"
    else
        [ "$pb_poll_q" = "$pb_n" ] || die "$pb_host's drive took ${pb_poll_q:-no} poll queues of $pb_n: $pb_split"
        [ "$pb_drive_poll" = 1 ] || die "$pb_host's $pb_disk reads io_poll $pb_drive_poll with $pb_n poll queues"
        [ "$pb_dm_poll" = 1 ] || die "$pb_host's $pb_dm, its /xfs volume, reads io_poll $pb_dm_poll with $pb_n poll queues on its drive: no read of its tables would poll"
        pb_cache=$(on "$pb_host" "cat /sys/block/$pb_disk/queue/write_cache")
        if [ -s "$LAB/queues-$pb_host" ] && [ "$pb_default_q" -lt "$(cat "$LAB/queues-$pb_host")" ] && [ -z "$POLL_FEWER_OK" ] \
            && [ "$pb_cache" != "write through" ]; then
            die "$pb_host's drive keeps $pb_default_q interrupt-driven queues with $pb_n polled, where it kept $(cat "$LAB/queues-$pb_host"): POLL_FEWER_OK=1 runs it so"
        fi
    fi
    echo "$pb_n" > "$LAB/poll-$pb_host"
    hold_host "$pb_host"
}

# europa's Optane bound again at n polled queues, 0 for none, its mounts taken down and put back, and the
# module's own value put back at once; never the drive / is on
optane_bind() {
    ob_n=$1
    ob_src=$(findmnt -n -o SOURCE /optane) || die "europa's /optane is not mounted"
    ob_uuid=$(findmnt -n -o UUID /optane)
    ob_disk=$(root_drive europa /optane)
    ob_pci=$(basename "$(readlink -f "/sys/block/$ob_disk/device/device")")
    ob_root=$(root_drive europa /)
    ob_rootpci=$(basename "$(readlink -f "/sys/block/$ob_root/device/device")")
    { [ -n "$ob_uuid" ] && [ -n "$ob_pci" ] && [ -n "$ob_rootpci" ] && [ "$ob_pci" != "$ob_rootpci" ]; } \
        || die "europa's /optane ($ob_src, $ob_disk at ${ob_pci:-?}) shares its root's drive ($ob_root at ${ob_rootpci:-?}), or one was not found"
    ob_loop=""
    if mountpoint -q /optane2; then ob_loop=1; fi
    # nothing of the run's, the tmdb node's or anybody's left open on it
    ob_users=$(sudo -n fuser -m /optane 2>/dev/null; if [ -n "$ob_loop" ]; then sudo -n fuser -m /optane2 2>/dev/null; fi)
    [ -z "$(echo "$ob_users" | tr -d ' \n')" ] || die "europa's /optane is held open by $ob_users"
    # kept before anything is changed, pending until the drive is checked, so a run that dies on the way binds it back
    echo "$ob_n pending" > "$LAB/poll-europa"
    ob_param=$(cat /sys/module/nvme/parameters/poll_queues)
    if [ -n "$ob_loop" ]; then sudo -n umount /optane2 || die "europa's /optane2 would not unmount"; fi
    sudo -n umount /optane || die "europa's /optane would not unmount"
    changed "europa: /optane${ob_loop:+ and /optane2} unmounted"
    ob_since=$(date '+%Y-%m-%d %H:%M:%S')
    echo "$ob_n" | sudo -n tee /sys/module/nvme/parameters/poll_queues > /dev/null || die "europa refused nvme poll_queues=$ob_n"
    echo "$ob_pci" | sudo -n tee /sys/bus/pci/drivers/nvme/unbind > /dev/null || die "europa's Optane ($ob_pci) would not unbind"
    echo "$ob_pci" | sudo -n tee /sys/bus/pci/drivers/nvme/bind > /dev/null || die "europa's Optane ($ob_pci) would not bind again"
    # the module's own value back at once, so no drive probed later takes the run's
    echo "$ob_param" | sudo -n tee /sys/module/nvme/parameters/poll_queues > /dev/null
    changed "europa: the Optane ($ob_pci) unbound and bound again at nvme poll_queues=$ob_n, the module's own $ob_param put back"
    ob_tries=0
    until [ -e "/dev/disk/by-uuid/$ob_uuid" ]; do
        sleep 1; ob_tries=$((ob_tries + 1))
        [ "$ob_tries" -lt 60 ] || die "europa's Optane came back with no filesystem $ob_uuid"
    done
    sudo -n mount /optane || die "europa's /optane would not mount again"
    if [ -n "$ob_loop" ]; then sudo -n mount /optane2 || die "europa's /optane2 would not mount again"; fi
    changed "europa: /optane${ob_loop:+ and /optane2} mounted again"
    ob_disk=$(root_drive europa /optane)
    ob_split=$(sudo -n journalctl -k --since "$ob_since" --no-pager | grep -oE 'nvme[0-9]+: [0-9]+/[0-9]+/[0-9]+ default/read/poll queues' | tail -n 1)
    ob_poll=$(cat "/sys/block/$ob_disk/queue/io_poll")
    changed "europa: the Optane is $ob_disk: ${ob_split:-no queue line in its kernel log}; io_poll $ob_poll; cache $(cat "/sys/block/$ob_disk/queue/write_cache")"
    ob_default_q=$(echo "$ob_split" | sed -n 's/.*: \([0-9]*\)\/[0-9]*\/[0-9]* .*/\1/p')
    ob_poll_q=$(echo "$ob_split" | sed -n 's/.*: [0-9]*\/[0-9]*\/\([0-9]*\) .*/\1/p')
    [ -n "$ob_default_q" ] || die "europa's kernel log says nothing of its Optane's queues"
    if [ "$ob_n" -eq 0 ]; then
        { [ "$ob_poll_q" = 0 ] && [ "$ob_poll" = 0 ]; } || die "europa's Optane polls with no poll queues asked: $ob_split, io_poll $ob_poll"
        [ -s "$LAB/queues-europa" ] || echo "$ob_default_q" > "$LAB/queues-europa"
    else
        [ "$ob_poll_q" = "$ob_n" ] || die "europa's Optane took ${ob_poll_q:-no} poll queues of $ob_n: $ob_split"
        [ "$ob_poll" = 1 ] || die "europa's $ob_disk reads io_poll $ob_poll with $ob_n poll queues"
        ob_cache=$(cat "/sys/block/$ob_disk/queue/write_cache")
        if [ -s "$LAB/queues-europa" ] && [ "$ob_default_q" -lt "$(cat "$LAB/queues-europa")" ] && [ -z "$POLL_FEWER_OK" ] \
            && [ "$ob_cache" != "write through" ]; then
            die "europa's Optane keeps $ob_default_q interrupt-driven queues with $ob_n polled, where it kept $(cat "$LAB/queues-europa"): POLL_FEWER_OK=1 runs it so"
        fi
    fi
    echo "$ob_n" > "$LAB/poll-europa"
}

# every host's drive at n polled queues, each moved only where the run left it otherwise, the Zen1 hosts booted
# at once; nothing in a run that moves no drive
poll_want() {
    pw_n=${1:-0}
    poll_run || return 0
    case $pw_n in '' | *[!0-9]*) die "POLL names $pw_n, not a number of queues" ;; esac
    pw_pids=""
    for pw_host in $POLL_HOSTS; do
        if [ "$(poll_state "$pw_host")" != "$pw_n" ]; then
            poll_boot "$pw_host" "$pw_n" &
            pw_pids="$pw_pids $!"
        fi
    done
    if [ "$(poll_state europa)" != "$pw_n" ]; then
        optane_bind "$pw_n" &
        pw_pids="$pw_pids $!"
    fi
    pw_failed=""
    for pw_pid in $pw_pids; do wait "$pw_pid" || pw_failed=1; done
    [ -z "$pw_failed" ] || die "a host's drive did not take $pw_n polled queues: $CHANGES says which"
}

# every host's drive in the run's own state before its first round, no polled queues, so every round runs on a
# host booted, or a drive bound, for the run whatever its side; a state another run never put back stops it
poll_begin() {
    poll_run || return 0
    for pg_host in $POLL_HOSTS europa; do
        [ ! -e "$LAB/poll-$pg_host" ] || die "$LAB/poll-$pg_host holds a drive's state never put back: put it back by hand first"
    done
    poll_want 0
}

# every drive the run moved put back: a Zen1 host booted again at no polled queues where it has any, then its
# drop-in removed, so its next boot is its own default again; europa's Optane bound again at none. Said
# loudly and never fatal, since a trap runs it
poll_restore() {
    pr_pids=""
    for pr_host in $POLL_HOSTS; do
        [ -s "$LAB/poll-$pr_host" ] || continue
        if [ "$(cat "$LAB/poll-$pr_host")" != 0 ]; then
            ( poll_boot "$pr_host" 0 ) &
            pr_pids="$pr_pids $!"
        fi
    done
    for pr_pid in $pr_pids; do wait "$pr_pid" || echo "m23-lab: a Zen1 host was not booted back at no polled queues: $CHANGES says which" >&2; done
    for pr_host in $POLL_HOSTS; do
        [ -s "$LAB/poll-$pr_host" ] || continue
        if [ "$(cat "$LAB/poll-$pr_host")" != 0 ]; then
            echo "m23-lab: $pr_host still boots at $(cat "$LAB/poll-$pr_host") polled queues: boot it back by hand" >&2
        elif on "$pr_host" "sudo -n rm -f $POLL_GRUB && sudo -n update-grub > /dev/null 2>&1"; then
            changed "$pr_host: $POLL_GRUB removed, update-grub: its next boot is its own default again"
            rm -f "$LAB/poll-$pr_host"
        else
            echo "m23-lab: $pr_host's $POLL_GRUB was not removed: remove it and run update-grub by hand" >&2
        fi
    done
    if [ -s "$LAB/poll-europa" ]; then
        if [ "$(cat "$LAB/poll-europa")" != 0 ]; then
            ( optane_bind 0 ) || echo "m23-lab: europa's Optane was not bound back at no polled queues: bind it again by hand" >&2
        fi
        [ "$(cat "$LAB/poll-europa")" != 0 ] || rm -f "$LAB/poll-europa"
    fi
}

# the null device a Zen1 host's WAL is on (X44): a memory-backed null_blk of NULL_GB with XFS, mounted with
# discard so a removed segment gives its memory back, made fresh for one cluster on every Zen1 host
waldev_setup() {
    for wd_host in $POLL_HOSTS; do
        [ ! -e "$LAB/waldev-$wd_host" ] || die "$LAB/waldev-$wd_host holds a null device never removed: remove it by hand first"
        [ "$(on "$wd_host" "lsmod | grep -c '^null_blk '")" = 0 ] || die "$wd_host has null_blk loaded already"
        echo made > "$LAB/waldev-$wd_host"
        on "$wd_host" "sudo -n modprobe null_blk nr_devices=1 gb=$NULL_GB queue_mode=2 bs=4096 memory_backed=1 discard=1 poll_queues=0 \
            && sudo -n mkfs.xfs -q -f /dev/nullb0 && sudo -n mkdir -p $NULL_MOUNT && sudo -n mount -o discard /dev/nullb0 $NULL_MOUNT" \
            || die "$wd_host's null device could not be made"
        # a null_blk keeps a poll queue unless told not to, which would put the archive maps' reads on the poll ring
        [ "$(on "$wd_host" "cat /sys/block/nullb0/queue/io_poll")" = 0 ] || die "$wd_host's null device polls"
        changed "$wd_host: null_blk loaded (gb=$NULL_GB queue_mode=2 bs=4096 memory_backed=1 discard=1 poll_queues=0), XFS on /dev/nullb0 at $NULL_MOUNT, discard"
    done
}

# every null device waldev_setup made taken away, whichever way a cluster ends; never fatal
waldev_clean() {
    for wc_host in $POLL_HOSTS; do
        [ -s "$LAB/waldev-$wc_host" ] || continue
        if on "$wc_host" "if mountpoint -q $NULL_MOUNT; then sudo -n umount $NULL_MOUNT; fi; sudo -n rmdir $NULL_MOUNT 2>/dev/null; \
            if lsmod | grep -q '^null_blk '; then sudo -n rmmod null_blk; fi; ! lsmod | grep -q '^null_blk '"; then
            changed "$wc_host: $NULL_MOUNT unmounted and removed, null_blk unloaded"
            rm -f "$LAB/waldev-$wc_host"
        else
            echo "m23-lab: $wc_host's null device was not taken away: unmount $NULL_MOUNT and rmmod null_blk by hand" >&2
        fi
    done
}

# every host's kernel clean of an oops since it booted, checked at a round's end in a run that moves its hosts
# (X44): a report is kept whole under $OUT/kernel with the host's kernel and the round before the run stops, so
# the trap's reboot loses nothing of it
kernel_clean() {
    hosts_moved || return 0
    kc_bad=""
    for kc_host in $HOSTS; do
        kc_lines=$(on "$kc_host" "sudo -n journalctl -k -b --no-pager | grep -cE 'BUG:|Oops|general protection fault|kernel BUG'")
        if [ "${kc_lines:-0}" != 0 ]; then
            mkdir -p "$OUT/kernel"
            kc_kernel=$(on "$kc_host" "uname -r")
            on "$kc_host" "sudo -n journalctl -k -b --no-pager -o short-iso-precise" > "$OUT/kernel/$kc_host-$kc_kernel-$1.log"
            changed "$kc_host: its kernel ($kc_kernel) logged an oops in $1, kept at $OUT/kernel/$kc_host-$kc_kernel-$1.log"
            kc_bad="$kc_bad $kc_host"
        fi
    done
    [ -z "$kc_bad" ] || die "a kernel oopsed in $1 on$kc_bad: $OUT/kernel holds each report"
}

# the rates the cell's workloads are offered at (F170), as workload=rate comma separated, such as
# rw50=5800,insert100=2500: X44's side C, whose WAL costs nothing, ran a closed loop's cell at twice its other sides'
# load and through its feed, so every side's cell is offered one load. Each capture is offered only its own
# workloads' rates, which `rates_for` picks out, since a spec refuses a rate for a workload it does not run
CELL_RATES=${CELL_RATES:-}

# the `--rate` flag of a capture that runs these workloads, comma separated, or nothing where CELL_RATES names
# none of them
rates_for() {
    [ -n "$CELL_RATES" ] || return 0
    rf_kept=$(echo "$CELL_RATES" | tr ',' '\n' | awk -F= -v want=",$1," 'index(want, "," $1 ",") { print }' | paste -sd, -)
    [ -z "$rf_kept" ] || printf -- '--rate %s' "$rf_kept"
}

# a round's device evidence (X44): every host's m23-dev-snap.sh at a moment of the round, appended to a file
dev_snap() {
    hosts_moved || return 0
    for ds_host in $HOSTS; do
        if [ "$ds_host" = europa ]; then
            sh "$DEV_SNAP" "$2"
        else
            ssh -o BatchMode=yes "$ds_host" sh -s -- "$2" < "$DEV_SNAP"
        fi
    done >> "$1"
}

# item 357's run: the rounds' own preload on a fresh cluster, which every round of the exit begins with,
# and the cluster destroyed; the capture keeps what every member shed by cause and what the preload
# sent again by code (preload-sheds-waited-out.md), which m23-preload-report.py reads
load_round() {
    lr_name=m23-load-r$1
    [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$lr_name" ] \
        && die "$LAB/captures/$lr_name is there already: another LAB, or OVERWRITE=1 to take it again"
    node_env_set
    bootstrap
    capture "$lr_name" "$LOAD" "$PRELOAD"
    teardown
    node_env_gone
}

# item 355's run: a scan round without its Big capture, its captures named as a round's are, so `fetch`
# and every report read them as they read the rounds': the preload, a restart, and the cell beside a full
# scan of Keyword, where a scan's tablet was given up (scan-pages-served-in-turn.md)
# the side of an A/B run's round n (AB_SIDES=1, or a rewrite round), its build and environment set and
# the side written beside its captures; nothing outside an A/B
ab_side() {
    [ -n "${AB_SIDES:-}${REWRITE_ONLY:-}" ] || return 0
    as_side=$(echo "$AB_ORDER" | awk -v n="$1" '{ print $n }')
    case $as_side in
        A) BUILD=$AB_A; NODE_ENV=$AB_A_ENV; WAL_MODE=$AB_A_WAL; SEGMENT=$AB_A_SEGMENT; IOWQ=$AB_A_IOWQ; BENCH_FLAGS=$AB_A_BENCH; POLL=$AB_A_POLL; WALDEV=$AB_A_WALDEV; SCANS=${AB_A_SCANS:-$RUN_SCANS}; LEVELS=${AB_A_LEVELS:-$RUN_LEVELS} ;;
        B) BUILD=$AB_B; NODE_ENV=$AB_B_ENV; WAL_MODE=$AB_B_WAL; SEGMENT=$AB_B_SEGMENT; IOWQ=$AB_B_IOWQ; BENCH_FLAGS=$AB_B_BENCH; POLL=$AB_B_POLL; WALDEV=$AB_B_WALDEV; SCANS=${AB_B_SCANS:-$RUN_SCANS}; LEVELS=${AB_B_LEVELS:-$RUN_LEVELS} ;;
        C) BUILD=$AB_C; NODE_ENV=$AB_C_ENV; WAL_MODE=$AB_C_WAL; SEGMENT=$AB_C_SEGMENT; IOWQ=$AB_C_IOWQ; BENCH_FLAGS=$AB_C_BENCH; POLL=$AB_C_POLL; WALDEV=$AB_C_WALDEV; SCANS=${AB_C_SCANS:-$RUN_SCANS}; LEVELS=${AB_C_LEVELS:-$RUN_LEVELS} ;;
        *) die "AB_ORDER names no side A, B or C for round $1" ;;
    esac
    build_ok
    mkdir -p "$LAB/captures"
    echo "side $as_side: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/x16-node" | cut -c1-16); env [$NODE_ENV]; wal [${WAL_MODE:-buffered}]; segment [${SEGMENT:-default}]; iowq [${IOWQ:-default}]; bench [$BENCH_FLAGS]; poll [${POLL:-none}]; waldev [${WALDEV:-with the archives}]; scans [${SCANS:-the product's defaults}]; levels [${LEVELS:-the product's defaults}]" \
        > "$LAB/captures/m23-r$1-side.txt"
}

# a quick pass's order: one side-round a side AB_ORDER names, in the order it first names them, so a third
# side is proved as the first two are (O147)
quick_order() {
    echo "$AB_ORDER" | tr ' ' '\n' | awk 'NF && !seen[$0]++' | tr '\n' ' '
}

# how many rounds an A/B run takes: one a side named in AB_ORDER
ab_rounds() {
    echo "$AB_ORDER" | wc -w
}

# a rewrite round (O150): its side's build, the cluster bootstrapped fresh, the rewrite cell preloaded
# alone, a restart so every row starts from its archives, the cell overwriting them warmed past item
# 351's change of flush with every member's own figures read each second, and the cluster destroyed
rewrite_round() {
    rr_prefix=m23-r$1
    for rr_which in load rewrite mem; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$rr_prefix-$rr_which" ] \
            && die "$LAB/captures/$rr_prefix-$rr_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    rr_secs=$CELL_SECS; rr_warm=100
    if [ -n "${QUICK:-}" ]; then rr_secs=15; rr_warm=5; fi
    rr_dir=$LAB/captures/$rr_prefix-mem
    mkdir -p "$rr_dir"
    cp "$LAB/captures/$rr_prefix-side.txt" "$rr_dir/side.txt"
    node_env_set
    bootstrap
    node_env_read "$rr_dir/env.txt"
    capture "$rr_prefix-load" "$CELL_LOAD" "$REWRITE_PRELOAD" "$REWRITE_DATASET"
    restart_settled
    m23_cmd stats -i "$LAB/inventories/m23.yml" --json --watch 1 > "$rr_dir/stats.json" 2> "$rr_dir/stats.err" &
    rr_stats=$!
    capture "$rr_prefix-rewrite" "--preloaded --yes-events --workloads rw50 --bundles 1 --tables Cell:1 --on-exhaust wrap --duration $rr_secs --warmup $rr_warm --runs 1" \
        "$REWRITE_PRELOAD" "$REWRITE_DATASET"
    kill_tree "$rr_stats"
    gzip -f "$rr_dir/stats.json"
    teardown
    node_env_gone
}

keyword_round() {
    kr_prefix=m23-r$1
    for kr_which in load keyword; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$kr_prefix-$kr_which" ] \
            && die "$LAB/captures/$kr_prefix-$kr_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    node_env_set
    bootstrap
    capture "$kr_prefix-load" "$LOAD" "$PRELOAD"
    restart_settled
    node_env_read "$LAB/captures/$kr_prefix-env.txt"
    capture "$kr_prefix-keyword" "$COMMON $TIMES $KEYWORD $BENCH_FLAGS" "$PRELOAD"
    teardown
    node_env_gone
}

# whether a round is one bootstrapped with SCANS_ALT's scan settings (item 359's run)
alt_round() {
    case " $ALT_ROUNDS " in *" $1 "*) return 0 ;; esac
    return 1
}

# every host's whole disk under the root its node's tables are on, a line a host, so a report reads
# the device the cell's reads and the scan's share
root_disks() {
    : > "$1"
    for rd_host in $HOSTS; do
        case $rd_host in europa) rd_root=/optane ;; *) rd_root=/xfs ;; esac
        rd_disk=$(on "$rd_host" "lsblk -s -n -o NAME,TYPE \"\$(findmnt -n -o SOURCE $rd_root)\" | awk '\$2 == \"disk\" { gsub(/[^a-z0-9]/, \"\", \$1); print \$1 }'")
        [ -n "$rd_disk" ] || die "no whole disk under $rd_host's $rd_root"
        echo "$rd_host $rd_root $rd_disk" >> "$1"
    done
}

# item 359's run: a scan round without its Keyword capture, named as a round's are, its Big capture
# beside every host's devices and node threads sampled each second, pinned clear of every shard, and
# every member's own figures read each second, so the cell's slow reads beside a scan of Big are read
# by the member that served them, its device and its shards; a round in ALT_ROUNDS is bootstrapped
# with SCANS_ALT's scan settings, and every round's are kept beside its samples
big_round() {
    br_prefix=m23-r$1
    for br_which in load big samples; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$br_prefix-$br_which" ] \
            && die "$LAB/captures/$br_prefix-$br_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    br_dir=$LAB/captures/$br_prefix-samples
    mkdir -p "$br_dir"
    # an A/B round's side, which the reports group its rounds by
    if [ -n "${AB_SIDES:-}" ]; then cp "$LAB/captures/$br_prefix-side.txt" "$br_dir/side.txt"; fi
    # this round's scan settings, SCANS_ALT's in an alternate round, written into its inventory
    br_saved=${SCANS:-}
    br_common=$COMMON
    if alt_round "$1"; then
        SCANS=$SCANS_ALT
        # the scan's event cut at a whole scan's length, in place of the twenty minutes it may take
        if [ -n "$ALT_EVENT_TIMEOUT" ]; then
            br_common=$(printf '%s' "$COMMON" | sed "s/--event-timeout [0-9]*/--event-timeout $ALT_EVENT_TIMEOUT/")
            printf '%s\n' "$br_common" | grep -q -- "--event-timeout $ALT_EVENT_TIMEOUT" || die "COMMON carries no event timeout to cut"
        fi
    fi
    # the paced stream beside its arms, which a gate counting a WAL's syncs is shut by (X43)
    printf 'paced Keyword inserts: %s a second\n' "$PACED_RATE" > "$br_dir/paced.txt"
    # and its Bulk level settings (M40's exit), the product's defaults where the side names none
    printf '%s\n' "${LEVELS:-the product's defaults}" > "$br_dir/levels.txt"
    if [ "$br_common" = "$COMMON" ]; then
        printf '%s\n' "${SCANS:-the product's defaults}" > "$br_dir/scans.txt"
    else
        printf '%s, its event cut at %s s\n' "${SCANS:-the product's defaults}" "$ALT_EVENT_TIMEOUT" > "$br_dir/scans.txt"
    fi
    node_env_set
    bootstrap
    SCANS=$br_saved
    cp "$LAB/inventories/m23.yml" "$br_dir/inventory.yml"
    dev_snap "$br_dir/devices.txt" start
    capture "$br_prefix-load" "$LOAD" "$PRELOAD"
    restart_settled "$br_dir/restart.txt"
    node_env_read "$LAB/captures/$br_prefix-env.txt"
    root_disks "$br_dir/disks.txt"
    # every host each second and every member's figures, an hour at most, from here to the capture's end
    samplers_start "$br_dir" $(($(date +%s) + 3600)) "$SAMPLER_CPU"
    m23_cmd stats -i "$LAB/inventories/m23.yml" --json --watch 1 > "$br_dir/stats.json" 2> "$br_dir/stats.err" &
    # kept with the samplers, so a way out that stops them stops it too
    SAMPLERS="$SAMPLERS $!"
    dev_snap "$br_dir/devices.txt" capture
    capture "$br_prefix-big" "$br_common $TIMES $BIG $BENCH_FLAGS $(rates_for rw50)" "$PRELOAD"
    dev_snap "$br_dir/devices.txt" end
    kernel_clean "$br_prefix"
    samplers_stop
    gzip -f "$br_dir"/samples-*.log "$br_dir/stats.json"
    teardown
    node_env_gone
}

# whether a replay round is a control, its fio's times kept and no fio run (item 359's replay)
replay_off_round() {
    case " $REPLAY_OFF_ROUNDS " in *" $1 "*) return 0 ;; esac
    return 1
}

# the replay's file on every replay host, in a directory of its own made for it, written whole and
# synced once before the first round, the directory recorded so every way out removes it
replay_setup() {
    for rs_host in $REPLAY_HOSTS; do
        on "$rs_host" "mkdir $REPLAY_DIR" || die "$rs_host's $REPLAY_DIR could not be made: is a run's left there?"
        FALL_MADE="$FALL_MADE $rs_host:$REPLAY_DIR"
        changed "$rs_host: $REPLAY_DIR made for item 359's replay"
        on "$rs_host" "fio --name=replay-file --filename=$REPLAY_DIR/replay.dat --rw=write --bs=1M --size=$REPLAY_FILE \
            --direct=1 --ioengine=psync --end_fsync=1 --output-format=terse > /dev/null" || die "$rs_host's replay file was not written"
    done
}

# every replay host's fio started in the background REPLAY_AT seconds from now, reading its file as a
# whole scan of Big read the device, or, in a control round, the same seconds waited out with no fio;
# each host's start and end, by this host's clock, kept beside the samples; REPLAYS keeps the
# processes, which the caller waits for
replay_start() {
    rp_dir=$1; rp_on=$2
    REPLAYS=""
    for rp_host in $REPLAY_HOSTS; do
        (
            sleep "$REPLAY_AT"
            echo "start $(date +%s.%N)"
            if [ "$rp_on" = on ]; then
                # pinned with the sampler, clear of every shard; its output is fio's own figures
                ssh -o BatchMode=yes "$rp_host" "taskset -c $SAMPLER_CPU fio --name=replay --filename=$REPLAY_DIR/replay.dat \
                    --rw=randread --bssplit=$REPLAY_BSSPLIT --blockalign=4k --direct=1 --ioengine=io_uring --iodepth=16 \
                    --rate_iops=$REPLAY_IOPS --rate_process=poisson --time_based --runtime=$REPLAY_SECS \
                    --output-format=json" > "$rp_dir/fio-$rp_host.json"
            else
                sleep "$REPLAY_SECS"
            fi
            echo "end $(date +%s.%N)"
        ) > "$rp_dir/replay-$rp_host.txt" 2>&1 &
        REPLAYS="$REPLAYS $!"
    done
}

# item 359's replay: a round's preload, the Big capture's arms before its scan arm, then the cell alone
# with the scan's reads replayed on the Zen1 hosts' 970 EVOs by fio from about where a scan is asked,
# or with nothing beside it in a control round, every host's devices and node threads sampled each
# second and every member's own figures read each second over that arm
replay_round() {
    rr_prefix=m23-r$1
    for rr_which in load lead replay samples; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/$rr_prefix-$rr_which" ] \
            && die "$LAB/captures/$rr_prefix-$rr_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    rr_dir=$LAB/captures/$rr_prefix-samples
    mkdir -p "$rr_dir"
    # the round's side, which the report groups it by
    if replay_off_round "$1"; then rr_on=off; else rr_on=on; fi
    if [ "$rr_on" = on ]; then echo "fio replay" > "$rr_dir/side.txt"; else echo "no replay" > "$rr_dir/side.txt"; fi
    printf '%s\n' "${SCANS:-the product's defaults}" > "$rr_dir/scans.txt"
    echo "$REPLAY_IOPS reads a second, $REPLAY_BSSPLIT, Poisson, 16 deep, ${REPLAY_SECS} s, ${REPLAY_AT} s after the arm's capture began" \
        > "$rr_dir/replay.txt"
    node_env_set
    bootstrap
    cp "$LAB/inventories/m23.yml" "$rr_dir/inventory.yml"
    capture "$rr_prefix-load" "$LOAD" "$PRELOAD"
    restart_settled
    node_env_read "$LAB/captures/$rr_prefix-env.txt"
    root_disks "$rr_dir/disks.txt"
    capture "$rr_prefix-lead" "$COMMON $TIMES $LEAD" "$PRELOAD"
    # every host each second and every member's figures over the replay's arm, half an hour at most
    samplers_start "$rr_dir" $(($(date +%s) + 1800)) "$SAMPLER_CPU"
    m23_cmd stats -i "$LAB/inventories/m23.yml" --json --watch 1 > "$rr_dir/stats.json" 2> "$rr_dir/stats.err" &
    SAMPLERS="$SAMPLERS $!"
    replay_start "$rr_dir" "$rr_on"
    # kept with the samplers too, so a way out that stops them stops these
    SAMPLERS="$SAMPLERS $REPLAYS"
    capture "$rr_prefix-replay" "$REPLAY_ARM" "$PRELOAD"
    for rr_pid in $REPLAYS; do wait "$rr_pid"; done
    samplers_stop
    gzip -f "$rr_dir"/samples-*.log "$rr_dir/stats.json"
    teardown
    node_env_gone
}

# item 351's run: the cell alone on a fresh cluster for two arms a rest apart, every host's devices,
# cpu and node threads sampled each second and every member's WAL and compactor figures read beside
# them, then the cluster destroyed; then the same flushes alone through fio (fall_fio)
fall_round() {
    for fr_which in load a b cluster fio; do
        [ -z "${OVERWRITE:-}" ] && [ -e "$LAB/captures/m23-fall-$fr_which" ] \
            && die "$LAB/captures/m23-fall-$fr_which is there already: another LAB, or OVERWRITE=1 to take it again"
    done
    [ -s "$SAMPLER" ] || die "no sampler at $SAMPLER"
    fr_dir=$LAB/captures/m23-fall-cluster
    bootstrap
    capture m23-fall-load "$LOAD" "$PRELOAD"
    restart_settled
    # the journals read from here, for any forced purge or long job the nodes logged
    fr_since=$(date -u '+%Y-%m-%d %H:%M:%S')
    # every sample until well past both arms and the rest between them
    samplers_start "$fr_dir" $(($(date +%s) + 2 * (FIO_SECS + 120) + REST_SECS + 600))
    m23_cmd stats -i "$LAB/inventories/m23.yml" --json --watch 1 > "$fr_dir/stats.json" 2> "$fr_dir/stats.err" &
    fr_stats=$!
    echo "== $(date -u +%FT%TZ) sampling every host each second into $fr_dir"
    capture m23-fall-a "$FALL" "$PRELOAD"
    echo "== $(date -u +%FT%TZ) resting ${REST_SECS}s"
    sleep "$REST_SECS"
    capture m23-fall-b "$FALL" "$PRELOAD"
    kill_tree "$fr_stats"
    samplers_stop
    for fr_host in $HOSTS; do
        on "$fr_host" "journalctl --utc --since '$fr_since' --no-pager | grep -F x16-node" > "$fr_dir/journal-$fr_host.txt"
    done
    teardown
    fall_fio
}

# each host's flushes a second and bytes a flush over the first arm's first fifty measured seconds,
# from its samples: `<syncs a second> <bytes a sync>`, the bytes rounded up to 4 KiB. A device whose
# cache writes through, europa's Optane, is sent no flush at all, so its writes a second stand in
fall_rate() {
    python3 -I -c 'import json, sys, datetime
samples, capture, host = sys.argv[1:4]
run = json.load(open(capture))["arms"][0]["runs"][0]
start = datetime.datetime.fromisoformat(run["started_at"].replace("Z", "+00:00")).timestamp() + 10
end = start + 50
# the whole NVMe under the latency root, named by the caller
device = sys.argv[4]
points = []
at = None
for line in open(samples):
    if line.startswith("@ "):
        at = float(line.split()[1])
        continue
    fields = line.split()
    if at is not None and len(fields) > 19 and fields[2] == device and start <= at <= end:
        points.append((at, int(fields[9]), int(fields[18]), int(fields[7])))
if len(points) < 2:
    sys.exit("too few samples of %s on %s" % (device, host))
(t0, s0, f0, w0), (t1, s1, f1, w1) = points[0], points[-1]
flushes = (f1 - f0) / (t1 - t0)
if flushes < 10:
    flushes = (w1 - w0) / (t1 - t0)
written = (s1 - s0) * 512 / (t1 - t0)
size = -(-int(written / max(flushes, 1)) // 4096) * 4096
print("%d %d" % (max(int(flushes), 1), max(size, 4096)))' "$@"
}

# the same flushes with no Shoal unit up: fio on every host at once, in a directory of its own on
# the node's filesystem, as many jobs as the node had shards, each writing and syncing at its share
# of the first arm's flushes a second, twice the rest apart, sampled as the cluster was
fall_fio() {
    ff_dir=$LAB/captures/m23-fall-fio
    mkdir -p "$ff_dir"
    no_bench_cluster
    for ff_host in $HOSTS; do
        case $ff_host in europa) ff_root=/optane; ff_jobs=6 ;; *) ff_root=/xfs; ff_jobs=5 ;; esac
        ff_disk=$(on "$ff_host" "lsblk -s -n -o NAME,TYPE \"\$(findmnt -n -o SOURCE $ff_root)\" | awk '\$2 == \"disk\" { gsub(/[^a-z0-9]/, \"\", \$1); print \$1 }'")
        [ -n "$ff_disk" ] || die "no whole disk under $ff_host's $ff_root"
        ff_rate=$(fall_rate "$LAB/captures/m23-fall-cluster/samples-$ff_host.log" "$LAB/captures/m23-fall-a/bench.json" "$ff_host" "$ff_disk") \
            || die "no rate for $ff_host"
        set -- $ff_rate
        echo "$ff_host $ff_root $ff_disk $ff_jobs $1 $2" >> "$ff_dir/rates.txt"
        on "$ff_host" "mkdir $ff_root/shoal-m23-fall" || die "$ff_host's $ff_root/shoal-m23-fall could not be made"
        FALL_MADE="$FALL_MADE $ff_host:$ff_root/shoal-m23-fall"
        changed "$ff_host: $ff_root/shoal-m23-fall made for item 351's fio run"
    done
    cat "$ff_dir/rates.txt"
    samplers_start "$ff_dir" $(($(date +%s) + 2 * (FIO_SECS + 60) + REST_SECS + 120))
    for ff_leg in a b; do
        echo "== $(date -u +%FT%TZ) fio $ff_leg, ${FIO_SECS}s"
        echo "$ff_leg start $(date +%s)" >> "$ff_dir/legs.txt"
        # every host's fio at once, each a background job of its own, waited for by its pid
        ff_pids=""
        while read -r ff_host ff_root ff_disk ff_jobs ff_flushes ff_size; do
            ff_each=$(( (ff_flushes + ff_jobs - 1) / ff_jobs ))
            on "$ff_host" "cd $ff_root/shoal-m23-fall && fio --name=fall --directory=$ff_root/shoal-m23-fall \
                --rw=write --bs=$ff_size --direct=1 --ioengine=psync --fdatasync=1 --rate_iops=$ff_each \
                --numjobs=$ff_jobs --size=512m --time_based --runtime=$FIO_SECS --group_reporting \
                --output-format=json" > "$ff_dir/fio-$ff_host-$ff_leg.json" &
            ff_pids="$ff_pids $!"
        done < "$ff_dir/rates.txt"
        for ff_pid in $ff_pids; do
            wait "$ff_pid" || die "fio $ff_leg failed on a host"
        done
        echo "$ff_leg end $(date +%s)" >> "$ff_dir/legs.txt"
        [ "$ff_leg" = b ] || { echo "== $(date -u +%FT%TZ) resting ${REST_SECS}s"; sleep "$REST_SECS"; }
    done
    samplers_stop
    fall_clean
}

# every directory fio's runs made removed, item 351's and item 359's replay's, on its way out or on any other
fall_clean() {
    for fc_made in ${FALL_MADE:-}; do
        fc_host=${fc_made%%:*}; fc_path=${fc_made#*:}
        # the only paths this removes are the runs' own, beside a root the cluster's directories are in
        case $fc_path in /xfs/shoal-m23-fall | /optane/shoal-m23-fall | "$REPLAY_DIR") ;; *) continue ;; esac
        on "$fc_host" "rm -rf $fc_path"
        changed "$fc_host: $fc_path removed"
    done
    FALL_MADE=""
}

# a side's worktree, by its name
# O151's mixed bench: the TMDB side cluster's inventory, tmdb_cluster.yaml's hosts, cores, memory and commit delays
# with every root on the SSDs as m23's are, one pool device a host beside them that the Posters bucket is bound to,
# and the side's WAL mode
mixed_inventory() {
    mi_path=$1
    mkdir -p "$(dirname "$mi_path")"
    # the replication block: its side's WAL mode (F138) and its segments' size (O149), each where a side names one
    mi_replication=""
    if [ -n "${WAL_MODE:-}" ]; then
        mi_replication="$mi_replication
  wal_mode: $WAL_MODE"
    fi
    if [ -n "${SEGMENT:-}" ]; then
        mi_replication="$mi_replication
  segment_bytes: $SEGMENT"
    fi
    [ -z "$mi_replication" ] || mi_replication="replication:$mi_replication"
    # where every shard's io_uring workers run, where a side names it (F139, O147's A/B)
    mi_iowq=""
    if [ -n "${IOWQ:-}" ]; then
        mi_iowq="      io_worker_cpus: $IOWQ"
    fi
    cat > "$mi_path" <<YAML
# O151's mixed bench on the lab, written by m23-lab.sh: the TMDB schema on tmdb_cluster.yaml's hosts and cores,
# its roots and one pool device a host on the SSDs, round 14's load and mixed bench
name: o151mix
server: $BUILD/target/deploy/release/tmdb-dataset-node
ports:
  client: 12700
  peer: 12701
  control: 12702
replication_factor: 3
control_voters: 3
$mi_replication
groups:
  bd795i:
    storage:
      latency: /optane/shoal-o151mix
    resources:
      cores: 6
      memory: 8Gi
      control_core_shared: false
      object_cpus: [16]
$mi_iowq
    devices:
      - {path: /optane/shoal-o151mix-pool, class: ssd}
    wal_commit_delay: 3ms
    lead_weight: 2
  v1000:
    storage:
      latency: /xfs/shoal-o151mix
    resources:
      cores: 5
      memory: 8Gi
      control_core_shared: false
      object_cpus: [1]
$mi_iowq
    devices:
      - {path: /xfs/shoal-o151mix-pool, class: ssd}
    wal_commit_delay: 2ms
tracing: Warn
user: shoal
admin: admin
pools:
  fast:
    class: ssd
    redundancy: {replicas: 3}
    failure_domain: host
buckets:
  Posters: {pool: fast}
nodes:
- name: europa
  address: 172.16.2.10
  group: bd795i
- name: titan
  group: v1000
- name: hyperion
  group: v1000
YAML
}

# one of the tmdb loader's commands, from its side's worktree's project, its deployments under $LAB alone
mixed_cmd() {
    # shellcheck disable=SC2068
    (cd "$BUILD/examples/tmdb_dataset" && SHOAL_BIN_DIR="$LAB/state-mixed/bin" SHOAL_DEPLOY_HOME="$LAB/state-mixed" \
        taskset -c $DRIVER_CPUS "$BUILD/target/deploy/release/tmdb-dataset-loader" "$@")
}

# each side's tmdb programs built and its worktree clean, and the csv there
mixed_ok() {
    for mo_tree in "$AB_A" "$AB_B" "$AB_C"; do
        [ -x "$mo_tree/target/deploy/release/tmdb-dataset-node" ] && [ -x "$mo_tree/target/deploy/release/tmdb-dataset-loader" ] \
            || die "build the tmdb programs in $mo_tree first (znver1, target/deploy, as \`build-drivers\` does)"
        [ -z "$(git -C "$mo_tree" status --porcelain --untracked-files=no)" ] || die "$mo_tree has uncommitted changes"
    done
    [ -s "$MIXED_CSV" ] || die "no csv at $MIXED_CSV"
}

# the pool's device directory on every host, made for the run, owned by the node's user; one there already is refused
mixed_pool() {
    case $1 in europa) echo /optane/shoal-o151mix-pool ;; *) echo /xfs/shoal-o151mix-pool ;; esac
}
MIXED_MADE=""
mixed_setup() {
    for ms_host in $HOSTS; do
        ms_pool=$(mixed_pool "$ms_host")
        on "$ms_host" "[ ! -e $ms_pool ]" || die "$ms_host has $ms_pool already"
        on "$ms_host" "sudo install -d -o shoal -g shoal -m 0750 $ms_pool" || die "$ms_pool could not be made on $ms_host"
        MIXED_MADE="$MIXED_MADE $ms_host"
        changed "$ms_host: $ms_pool made for O151's mixed bench, owned by shoal"
    done
}

# and removed once the run is done, on every way out: destroy emptied it, so only an empty directory goes
mixed_clean() {
    for mc_host in $MIXED_MADE; do
        mc_pool=$(mixed_pool "$mc_host")
        if on "$mc_host" "sudo rmdir $mc_pool"; then
            changed "$mc_host: $mc_pool removed"
        else
            changed "$mc_host: $mc_pool left, not empty"
        fi
    done
    MIXED_MADE=""
}

# one side-round of the mixed bench: the cluster bootstrapped fresh in its side's WAL mode, the csv loaded and timed,
# MIXED_SECS of the mixed bench, every host's whole NVMe sampled throughout, the cluster destroyed
mixed_round() {
    mx_round=$1; mx_side=$2
    mx_dir=$LAB/captures/mixed-r$mx_round-$mx_side
    [ -z "${OVERWRITE:-}" ] && [ -e "$mx_dir" ] && die "$mx_dir is there already: another LAB, or OVERWRITE=1 to take it again"
    case $mx_side in
        A) BUILD=$AB_A; WAL_MODE=$AB_A_WAL; SEGMENT=$AB_A_SEGMENT; IOWQ=$AB_A_IOWQ ;;
        B) BUILD=$AB_B; WAL_MODE=$AB_B_WAL; SEGMENT=$AB_B_SEGMENT; IOWQ=$AB_B_IOWQ ;;
        C) BUILD=$AB_C; WAL_MODE=$AB_C_WAL; SEGMENT=$AB_C_SEGMENT; IOWQ=$AB_C_IOWQ ;;
        *) die "AB_ORDER names $mx_side, not A, B or C" ;;
    esac
    mkdir -p "$mx_dir"
    echo "side $mx_side: $(git -C "$BUILD" log --oneline -1); node $(sha256sum "$BUILD/target/deploy/release/tmdb-dataset-node" | cut -c1-16); wal [${WAL_MODE:-buffered}]; segment [${SEGMENT:-default}]; iowq [${IOWQ:-default}]" > "$mx_dir/side.txt"
    mixed_inventory "$LAB/inventories/o151mix.yml"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) mixed-r$mx_round-$mx_side: bootstrapping the TMDB side cluster, its WALs ${WAL_MODE:-buffered}${SEGMENT:+, its segments $SEGMENT}${IOWQ:+, its io workers $IOWQ}"
    CURRENT=o151mix
    mixed_cmd bootstrap -i "$LAB/inventories/o151mix.yml" || die "the TMDB side cluster did not bootstrap"
    samplers_start "$mx_dir" $(($(date +%s) + 3600)) "$SAMPLER_CPU"
    mx_load_start=$(date +%s)
    echo "== $(date -u +%FT%TZ) loading ${MIXED_LIMIT:-every} row of $MIXED_CSV"
    # shellcheck disable=SC2086
    mixed_cmd load -i "$LAB/inventories/o151mix.yml" --dataset "$MIXED_CSV" ${MIXED_LIMIT:+--limit $MIXED_LIMIT} \
        > "$mx_dir/load.log" 2>&1 || die "the load failed: $mx_dir/load.log"
    mx_load_end=$(date +%s)
    echo "== $(date -u +%FT%TZ) the mixed bench, $MIXED_SECS s"
    # every node's threads at the bench's start and end (O147)
    node_threads "$mx_dir/threads.txt" start tmdb-dataset-node
    # its ids and keywords chosen from the rows loaded, so a quick pass's gets find what they ask for
    # shellcheck disable=SC2086
    mixed_cmd drive -i "$LAB/inventories/o151mix.yml" --dataset "$MIXED_CSV" --duration "$MIXED_SECS" \
        ${MIXED_LIMIT:+--sample $MIXED_LIMIT} --out "$mx_dir/drive.json" > "$mx_dir/drive.log" 2>&1 \
        || die "the mixed bench failed: $mx_dir/drive.log"
    mx_drive_end=$(date +%s)
    node_threads "$mx_dir/threads.txt" end tmdb-dataset-node
    samplers_stop
    gzip -f "$mx_dir"/samples-*.log
    printf 'load_start %s\nload_end %s\ndrive_end %s\n' "$mx_load_start" "$mx_load_end" "$mx_drive_end" > "$mx_dir/times.txt"
    tail -n 3 "$mx_dir/drive.log"
    teardown
}

# a drivers side's worktree: `before` its own, every other side the exit's (DRIVERS_AFTER)
drivers_tree() {
    case $1 in before) echo "$DRIVERS_BEFORE" ;; *) echo "$DRIVERS_AFTER" ;; esac
}

# the keys a `side=keys|side=keys` list names for a drivers side, or nothing
#   $1 - the list, DRIVERS_LEVELS or DRIVERS_DEVICES
#   $2 - the side
drivers_keys() {
    printf '%s\n' "$1" | tr '|' '\n' | sed -n "s/^ *$2=//p" | head -n 1
}

drivers_ok() {
    # every side DRIVERS_LEVELS or DRIVERS_DEVICES names is one DRIVERS_SIDES runs, so a misspelt side is never run
    # at the defaults
    for do_named in $(printf '%s|%s\n' "$DRIVERS_LEVELS" "$DRIVERS_DEVICES" | tr '|' '\n' | sed -n 's/^ *\([a-z0-9]*\)=.*/\1/p'); do
        case " $DRIVERS_SIDES " in *" $do_named "*) ;; *) die "DRIVERS_LEVELS or DRIVERS_DEVICES names $do_named, which DRIVERS_SIDES does not run" ;; esac
    done
    for do_side in $DRIVERS_SIDES; do
        do_tree=$(drivers_tree "$do_side")
        [ -x "$do_tree/target/deploy/release/tmdb-dataset-node" ] && [ -x "$do_tree/target/deploy/release/tmdb-dataset-loader" ] \
            || die "build the tmdb programs in $do_tree first (\`build-drivers\`)"
        [ -z "$(git -C "$do_tree" status --porcelain --untracked-files=no)" ] || die "$do_tree has uncommitted changes"
    done
}

# the tmdb programs built for the Zen1 hosts in each side's worktree, one after the other: glommio's
# build script configures liburing in the shared checkout, and two builds at once corrupt it
cmd_build_drivers() {
    bd_done=""
    for bd_side in $DRIVERS_SIDES; do
        bd_tree=$(drivers_tree "$bd_side")
        # sides that share a worktree build it once
        case " $bd_done " in *" $bd_tree "*) continue ;; esac
        bd_done="$bd_done $bd_tree"
        [ -d "$bd_tree" ] || die "no worktree at $bd_tree"
        (cd "$bd_tree" && CARGO_TARGET_DIR="$bd_tree/target/deploy" RUSTFLAGS="-C target-cpu=znver1" \
            cargo build -q --release -p tmdb-dataset) || die "the $bd_side side's build failed"
        echo "$bd_side: $(git -C "$bd_tree" log --oneline -1)"
        sha256sum "$bd_tree/target/deploy/release/tmdb-dataset-node" "$bd_tree/target/deploy/release/tmdb-dataset-loader"
    done
}

# one side's run of the drivers: the bench's own copy of tmdb_cluster.yaml, its node the side's
drivers_capture() {
    dc_side=$1; dc_round=$2
    dc_tree=$(drivers_tree "$dc_side")
    dc_label=m23-drivers-$dc_side-r$dc_round
    dc_out=$LAB/captures/$dc_label
    [ -z "${OVERWRITE:-}" ] && [ -e "$dc_out" ] && die "$dc_out is there already: another LAB, or OVERWRITE=1 to take it again"
    mkdir -p "$LAB/inventories"
    sed "s|^server: .*|server: $dc_tree/target/deploy/release/tmdb-dataset-node|" "$REPO/tmdb_cluster.yaml" > "$LAB/inventories/tmdb-$dc_side.yml"
    # the bulk pool's block, from its comment to its own failure domain, left out where asked (item 548)
    if [ -n "$DRIVERS_NO_BULK" ]; then
        sed -i '/^  # the disks, one a host/,/^    failure_domain: host$/d' "$LAB/inventories/tmdb-$dc_side.yml"
        grep -q '^  bulk:' "$LAB/inventories/tmdb-$dc_side.yml" && die "the bulk pool is still in $LAB/inventories/tmdb-$dc_side.yml"
    fi
    # the side's Bulk level settings, under a top-level `levels: bulk:` as F175 named them, and what ran beside its capture
    dc_levels=$(drivers_keys "$DRIVERS_LEVELS" "$dc_side")
    if [ -n "$dc_levels" ]; then
        printf 'levels:\n  bulk:\n    %s\n' "$(printf '%s\n' "$dc_levels" | sed 's/; */\
    /g')" >> "$LAB/inventories/tmdb-$dc_side.yml"
    fi
    # and its solid state devices' settings, in every `class: ssd` device's own mapping
    dc_devices=$(drivers_keys "$DRIVERS_DEVICES" "$dc_side")
    if [ -n "$dc_devices" ]; then
        dc_flow=$(printf '%s\n' "$dc_devices" | sed 's/; */, /g')
        sed -i "s|class: ssd}|class: ssd, $dc_flow}|" "$LAB/inventories/tmdb-$dc_side.yml"
        grep -q "class: ssd}" "$LAB/inventories/tmdb-$dc_side.yml" && die "a solid state device in $LAB/inventories/tmdb-$dc_side.yml lacks $dc_flow"
    fi
    mkdir -p "$LAB/captures"
    printf 'levels: %s\ndevices: %s\n' "${dc_levels:-the product's defaults}" "${dc_devices:-the product's defaults}" \
        > "$LAB/captures/$dc_label-levels.txt"
    roots_ok
    no_bench_cluster
    echo "== $(date -u +%FT%TZ) $dc_label ($(git -C "$dc_tree" rev-parse --short HEAD))"
    # shellcheck disable=SC2086
    (cd "$dc_tree/examples/tmdb_dataset" && SHOAL_BIN_DIR="$LAB/state-drivers/bin" SHOAL_DEPLOY_HOME="$LAB/state-drivers" \
        taskset -c $DRIVER_CPUS "$dc_tree/target/deploy/release/tmdb-dataset-loader" bench run \
        -i "$LAB/inventories/tmdb-$dc_side.yml" --dataset "$OBJECTS" $DRIVERS_SPEC \
        --basic --label "$dc_label" --out "$dc_out" ${OVERWRITE:+--overwrite}) || die "the capture $dc_label failed"
}

cmd_run() {
    [ -s "$DATASET/Big.jsonl" ] || die "no dataset at $DATASET"
    build_ok
    [ -n "${QUICK:-}" ] && ROUNDS=1
    mkdir -p "$LAB/captures" "$LAB/inventories" "$(dirname "$CHANGES")"
    no_bench_cluster
    hold
    CURRENT=
    FALL_MADE=""
    SAMPLERS=""
    trap 'samplers_stop; alloctrace_stop; faulttrace_stop; fall_clean; teardown; waldev_clean; mixed_clean; node_env_gone; nic_restore; poll_restore; restore' EXIT
    trap 'exit 143' INT TERM
    # every drive a run moves put in the run's own state first (X44), the hosts held again as each boots
    poll_begin
    if [ -n "${DRIVERS_ONLY:-}" ]; then
        drivers_ok
        [ -n "${QUICK:-}" ] && DRIVER_ROUNDS=1
        rn_round=1
        while [ "$rn_round" -le "$DRIVER_ROUNDS" ]; do
            # DRIVERS_SIDES' order in odd rounds and reversed in even ones: before first, then after first, by default
            if [ $((rn_round % 2)) -eq 1 ]; then
                rn_order=$DRIVERS_SIDES
            else
                rn_order=$(echo "$DRIVERS_SIDES" | awk '{ for (i = NF; i > 0; i--) printf "%s ", $i }')
            fi
            for rn_side in $rn_order; do drivers_capture "$rn_side" "$rn_round"; done
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${CHURN_ONLY:-}" ]; then
        [ -s "$CHURN_DATASET/Big.jsonl" ] || die "no churn dataset at $CHURN_DATASET"
        if [ -n "${QUICK:-}" ]; then SEGMENTS=$(echo "$SEGMENTS" | awk '{print $1}'); fi
        for rn_segment in $SEGMENTS; do churn_round "$rn_segment"; done
    elif [ -n "${FALL_ONLY:-}" ]; then
        fall_round
    elif [ -n "${MIXED_ONLY:-}" ]; then
        mixed_ok
        if [ -n "${QUICK:-}" ]; then AB_ORDER=$(quick_order); MIXED_SECS=20; MIXED_LIMIT=${MIXED_LIMIT:-20000}; fi
        mixed_setup
        rn_round=1
        for rn_side in $AB_ORDER; do
            mixed_round "$rn_round" "$rn_side"
            rn_round=$((rn_round + 1))
        done
        mixed_clean
    elif [ -n "${CELL_ONLY:-}" ]; then
        [ -n "${QUICK:-}" ] && AB_ORDER=$(quick_order)
        rn_round=1
        for rn_side in $AB_ORDER; do
            cell_round "$rn_round" "$rn_side"
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${REWRITE_ONLY:-}" ]; then
        [ -s "$REWRITE_DATASET/Cell.jsonl" ] || die "no rewrite folder at $REWRITE_DATASET"
        [ -n "${QUICK:-}" ] && AB_ORDER=$(quick_order)
        rn_round=1
        while [ "$rn_round" -le "$(ab_rounds)" ]; do
            ab_side "$rn_round"
            rewrite_round "$rn_round"
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${KEYWORD_ONLY:-}" ]; then
        [ -n "${QUICK:-}" ] && KEYWORD_ROUNDS=1
        # an A/B run takes a round a side of AB_ORDER
        if [ -n "${AB_SIDES:-}" ]; then
            [ -n "${QUICK:-}" ] && AB_ORDER=$(quick_order)
            KEYWORD_ROUNDS=$(ab_rounds)
        fi
        rn_round=1
        while [ "$rn_round" -le "$KEYWORD_ROUNDS" ]; do
            ab_side "$rn_round"
            keyword_round "$rn_round"
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${BIG_ONLY:-}" ]; then
        # an alternate round with nothing to alternate to would be the default round by another name
        [ -z "$ALT_ROUNDS" ] || [ -n "$SCANS_ALT" ] || die "ALT_ROUNDS names rounds but SCANS_ALT names no scan setting"
        [ -s "$SAMPLER" ] || die "no sampler at $SAMPLER"
        # an A/B run takes a round a side of AB_ORDER
        if [ -n "${AB_SIDES:-}" ]; then
            [ -n "${QUICK:-}" ] && AB_ORDER=$(quick_order)
            BIG_ROUNDS=$(ab_rounds)
        fi
        rn_round=1
        while [ "$rn_round" -le "$BIG_ROUNDS" ]; do
            ab_side "$rn_round"
            big_round "$rn_round"
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${BIGCELL_ONLY:-}" ]; then
        # X44: a side-round of AB_ORDER is its Big round then its cell round, both on the hosts as its side has
        # them, so a side that moves its hosts moves them once for both
        [ -s "$SAMPLER" ] || die "no sampler at $SAMPLER"
        [ -s "$DEV_SNAP" ] || die "no device snapshot script at $DEV_SNAP"
        AB_SIDES=1
        [ -n "${QUICK:-}" ] && AB_ORDER=$(quick_order)
        rn_round=1
        for rn_side in $AB_ORDER; do
            ab_side "$rn_round"
            big_round "$rn_round"
            cell_round "$rn_round" "$rn_side"
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${REPLAY_ONLY:-}" ]; then
        [ -s "$SAMPLER" ] || die "no sampler at $SAMPLER"
        # every replay host free of the run's own directory and with fio, before anything is made
        for rn_host in $REPLAY_HOSTS; do
            on "$rn_host" "command -v fio > /dev/null && [ ! -e $REPLAY_DIR ]" || die "$rn_host has no fio or has $REPLAY_DIR already"
        done
        [ -n "${QUICK:-}" ] && REPLAY_ROUNDS=2
        replay_setup
        rn_round=1
        while [ "$rn_round" -le "$REPLAY_ROUNDS" ]; do
            replay_round "$rn_round"
            rn_round=$((rn_round + 1))
        done
        fall_clean
    elif [ -n "${LOAD_ONLY:-}" ]; then
        [ -n "${QUICK:-}" ] && LOAD_ROUNDS=1
        rn_round=1
        while [ "$rn_round" -le "$LOAD_ROUNDS" ]; do
            load_round "$rn_round"
            rn_round=$((rn_round + 1))
        done
    elif [ -n "${CONTROL_ONLY:-}" ]; then
        [ -n "${QUICK:-}" ] && CONTROL_ROUNDS=1
        rn_round=1
        while [ "$rn_round" -le "$CONTROL_ROUNDS" ]; do
            control_round "$rn_round"
            rn_round=$((rn_round + 1))
        done
    else
        [ -z "$CONTROL_EVERY" ] || [ "$CONTROL_EVERY" -gt 0 ] 2>/dev/null || die "CONTROL_EVERY is $CONTROL_EVERY, not a count of rounds"
        [ "$ROUND_FROM" -ge 1 ] 2>/dev/null || die "ROUND_FROM is $ROUND_FROM, not a round"
        rn_round=$ROUND_FROM
        # the controls before ROUND_FROM's are numbered as the rounds before it would have numbered them
        rn_control=1
        [ -z "$CONTROL_EVERY" ] || rn_control=$(( (ROUND_FROM - 1) / CONTROL_EVERY + 1 ))
        # a resume past a control that failed runs that control again first, under its own number
        if [ -n "$CONTROL_FIRST" ]; then
            [ -n "$CONTROL_EVERY" ] && [ $(( (ROUND_FROM - 1) % CONTROL_EVERY )) -eq 0 ] && [ "$ROUND_FROM" -gt 1 ] \
                || die "CONTROL_FIRST needs a ROUND_FROM just past a control (CONTROL_EVERY=$CONTROL_EVERY, ROUND_FROM=$ROUND_FROM)"
            control_round $((rn_control - 1))
        fi
        while [ "$rn_round" -le "$ROUNDS" ]; do
            scan_round "$rn_round"
            # a control among the rounds, after every CONTROL_EVERY of them, numbered in turn
            if [ -n "$CONTROL_EVERY" ] && [ $((rn_round % CONTROL_EVERY)) -eq 0 ]; then
                control_round "$rn_control"
                rn_control=$((rn_control + 1))
            fi
            rn_round=$((rn_round + 1))
        done
    fi
    echo "== $(date -u +%FT%TZ) every round done"
}

cmd_start() {
    mkdir -p "$LAB/run"
    cp "$0" "$LAB/run/m23-lab.sh"
    cp "$SAMPLER" "$LAB/run/m23-fall-sample.sh"
    cp "$CPU_SAMPLER" "$LAB/run/m23-cpu-sample.sh"
    cp "$DEV_SNAP" "$LAB/run/m23-dev-snap.sh"
    if [ -n "$ALLOCTRACE" ]; then
        [ -s "$ALLOCTRACE_BT" ] || die "no allocator's trace at $ALLOCTRACE_BT"
        cp "$ALLOCTRACE_BT" "$LAB/run/o195-bursts.bt"
    fi
    if [ -n "$PRICETRACE" ]; then
        [ -n "$ALLOCTRACE" ] || die "PRICETRACE traces beside ALLOCTRACE: set both"
        [ -s "$PRICETRACE_BT" ] || die "no price's trace at $PRICETRACE_BT"
        cp "$PRICETRACE_BT" "$LAB/run/o219-price.bt"
    fi
    if [ -n "$FAULTTRACE" ]; then
        [ -s "$FAULTTRACE_BT" ] || die "no faults' trace at $FAULTTRACE_BT"
        mkdir -p "$LAB/run/o222"
        cp "$FAULTTRACE_BT" "$LAB/run/o222/o222-faults.bt"
    fi
    # refusing a manual stop or restart, as the stores legs' units do (Resolved #306), with a user
    # unit's open files raised past its soft 1024
    sudo systemd-run --unit=m23-lab --collect -p User="$(id -un)" -p Group="$(id -gn)" \
        -p KillMode=mixed -p TimeoutStopSec=600 -p RefuseManualStop=yes -p LimitNOFILE=524288 \
        -p WorkingDirectory="$REPO" --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
        --setenv=LAB="$LAB" --setenv=OUT="$OUT" --setenv=BUILD="$BUILD" --setenv=ROUNDS="$ROUNDS" \
        --setenv=DATASET="$DATASET" --setenv=CHURN_DATASET="$CHURN_DATASET" --setenv=SEGMENTS="$SEGMENTS" \
        --setenv=X16_DATASET="$X16_DATASET" --setenv=CELL_ROWS="$CELL_ROWS" --setenv=NODE_MEMORY="$NODE_MEMORY" \
        --setenv=QUICK="${QUICK:-}" --setenv=OVERWRITE="${OVERWRITE:-}" --setenv=CHURN_ONLY="${CHURN_ONLY:-}" --setenv=SCANS="${SCANS:-}" \
        --setenv=CONTROL_ONLY="${CONTROL_ONLY:-}" --setenv=CONTROL_ROUNDS="$CONTROL_ROUNDS" \
        --setenv=CONTROL_EVERY="$CONTROL_EVERY" --setenv=CONTROL_SECS="$CONTROL_SECS" \
        --setenv=ROUND_FROM="$ROUND_FROM" --setenv=CONTROL_FIRST="$CONTROL_FIRST" \
        --setenv=FALL_ONLY="${FALL_ONLY:-}" --setenv=REST_SECS="$REST_SECS" \
        --setenv=CELL_ONLY="${CELL_ONLY:-}" --setenv=AB_A="$AB_A" --setenv=AB_B="$AB_B" \
        --setenv=AB_A_ENV="$AB_A_ENV" --setenv=AB_B_ENV="$AB_B_ENV" --setenv=AB_ORDER="$AB_ORDER" \
        --setenv=AB_A_WAL="$AB_A_WAL" --setenv=AB_B_WAL="$AB_B_WAL" --setenv=WAL_MODE="$WAL_MODE" \
        --setenv=AB_A_SEGMENT="$AB_A_SEGMENT" --setenv=AB_B_SEGMENT="$AB_B_SEGMENT" --setenv=SEGMENT="$SEGMENT" \
        --setenv=CELL_RESTART="$CELL_RESTART" --setenv=RESTART_SECS="$RESTART_SECS" --setenv=RESTART_AT="$RESTART_AT" \
        --setenv=CELL_ARMS="$CELL_ARMS" --setenv=CELL_SECS="$CELL_SECS" --setenv=CELL_REST="$CELL_REST" \
        --setenv=ALLOCTRACE="$ALLOCTRACE" --setenv=PRICETRACE="$PRICETRACE" --setenv=FAULTTRACE="$FAULTTRACE" \
        --setenv=LOAD_ONLY="${LOAD_ONLY:-}" --setenv=LOAD_ROUNDS="$LOAD_ROUNDS" \
        --setenv=KEYWORD_ONLY="${KEYWORD_ONLY:-}" --setenv=KEYWORD_ROUNDS="$KEYWORD_ROUNDS" \
        --setenv=BIG_ONLY="${BIG_ONLY:-}" --setenv=BIG_ROUNDS="$BIG_ROUNDS" \
        --setenv=SCANS_ALT="$SCANS_ALT" --setenv=ALT_ROUNDS="$ALT_ROUNDS" --setenv=ALT_EVENT_TIMEOUT="$ALT_EVENT_TIMEOUT" \
        --setenv=REPLAY_ONLY="${REPLAY_ONLY:-}" --setenv=REPLAY_ROUNDS="$REPLAY_ROUNDS" \
        --setenv=REPLAY_OFF_ROUNDS="$REPLAY_OFF_ROUNDS" --setenv=REPLAY_IOPS="$REPLAY_IOPS" \
        --setenv=REPLAY_SECS="$REPLAY_SECS" --setenv=REPLAY_AT="$REPLAY_AT" --setenv=REPLAY_BSSPLIT="$REPLAY_BSSPLIT" \
        --setenv=CPU_SAMPLE="${CPU_SAMPLE:-}" --setenv=SAMPLER_CPU="$SAMPLER_CPU" \
        --setenv=NIC_ROUNDS="$NIC_ROUNDS" --setenv=NIC_CPU="$NIC_CPU" --setenv=NODE_ENV="$NODE_ENV" \
        --setenv=DRIVERS_ONLY="${DRIVERS_ONLY:-}" --setenv=DRIVERS_BEFORE="$DRIVERS_BEFORE" \
        --setenv=DRIVERS_AFTER="$DRIVERS_AFTER" --setenv=DRIVER_ROUNDS="$DRIVER_ROUNDS" --setenv=OBJECTS="$OBJECTS" \
        --setenv=AB_SIDES="${AB_SIDES:-}" --setenv=REWRITE_ONLY="${REWRITE_ONLY:-}" --setenv=EVENT_TIMEOUT="$EVENT_TIMEOUT" \
        --setenv=REWRITE_DATASET="$REWRITE_DATASET" --setenv=REWRITE_ROWS="$REWRITE_ROWS" \
        --setenv=MIXED_ONLY="${MIXED_ONLY:-}" --setenv=MIXED_CSV="$MIXED_CSV" --setenv=MIXED_SECS="$MIXED_SECS" \
        --setenv=MIXED_LIMIT="$MIXED_LIMIT" \
        --setenv=AB_C="$AB_C" --setenv=AB_C_ENV="$AB_C_ENV" --setenv=AB_C_WAL="$AB_C_WAL" --setenv=AB_C_SEGMENT="$AB_C_SEGMENT" \
        --setenv=AB_A_IOWQ="$AB_A_IOWQ" --setenv=AB_B_IOWQ="$AB_B_IOWQ" --setenv=AB_C_IOWQ="$AB_C_IOWQ" --setenv=IOWQ="$IOWQ" \
        --setenv=AB_A_BENCH="$AB_A_BENCH" --setenv=AB_B_BENCH="$AB_B_BENCH" --setenv=AB_C_BENCH="$AB_C_BENCH" \
        --setenv=BENCH_FLAGS="$BENCH_FLAGS" \
        --setenv=AB_A_SCANS="$AB_A_SCANS" --setenv=AB_B_SCANS="$AB_B_SCANS" --setenv=AB_C_SCANS="$AB_C_SCANS" \
        --setenv=LEVELS="${LEVELS:-}" --setenv=AB_A_LEVELS="$AB_A_LEVELS" --setenv=AB_B_LEVELS="$AB_B_LEVELS" --setenv=AB_C_LEVELS="$AB_C_LEVELS" \
        --setenv=DRIVERS_SIDES="$DRIVERS_SIDES" --setenv=DRIVERS_SPEC="$DRIVERS_SPEC" --setenv=DRIVERS_NO_BULK="$DRIVERS_NO_BULK" --setenv=DRIVERS_LEVELS="$DRIVERS_LEVELS" --setenv=DRIVERS_DEVICES="$DRIVERS_DEVICES" \
        --setenv=AB_A_POLL="$AB_A_POLL" --setenv=AB_B_POLL="$AB_B_POLL" --setenv=AB_C_POLL="$AB_C_POLL" --setenv=POLL="$POLL" \
        --setenv=AB_A_WALDEV="$AB_A_WALDEV" --setenv=AB_B_WALDEV="$AB_B_WALDEV" --setenv=AB_C_WALDEV="$AB_C_WALDEV" \
        --setenv=WALDEV="$WALDEV" --setenv=NULL_GB="$NULL_GB" --setenv=POLL_FEWER_OK="$POLL_FEWER_OK" \
        --setenv=BIGCELL_ONLY="${BIGCELL_ONLY:-}" --setenv=PACED_RATE="$PACED_RATE" --setenv=RUN_KERNEL="$RUN_KERNEL" --setenv=CELL_RATES="$CELL_RATES" \
        sh -c "exec sh $LAB/run/m23-lab.sh run >> $LAB/run/m23.log 2>&1"
    echo "started m23-lab; tail -f $LAB/run/m23.log"
}

cmd_stop() {
    st_main=$(systemctl show m23-lab -p MainPID --value)
    [ -n "$st_main" ] && [ "$st_main" != 0 ] || die "m23-lab is not running"
    # the script, then the bench under it, so its trap puts the hosts back once the bench exits
    kill -TERM "$st_main"
    for st_child in $(pgrep -P "$st_main"); do
        for st_bench in $st_child $(pgrep -P "$st_child"); do
            kill -INT "$st_bench" 2>/dev/null
        done
    done
    st_tries=0
    while [ "$(systemctl show m23-lab -p ActiveState --value)" != inactive ]; do
        st_tries=$((st_tries + 1)); [ $st_tries -lt 120 ] || die "m23-lab is still running"; sleep 5
    done
    tail -n 5 "$LAB/run/m23.log"
}

cmd_status() {
    systemctl show m23-lab -p ActiveState --value
    grep '^== ' "$LAB/run/m23.log" 2>/dev/null | tail -n 5
}

# every capture slimmed into the results by the exit's build, its per-second client series dropped
# but the cell's beside a scan and the control's, which the report cuts at the cell's feed's wrap
cmd_fetch() {
    mkdir -p "$OUT/m23"
    # the cell alone's side-rounds (CELL_ONLY): each capture slimmed with its seconds, and its side's
    # build, environment, resident sets and members' figures beside it
    for dir in "$LAB"/captures/cell-*/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        case $name in
            *-mem)
                mkdir -p "$OUT/cell/$name"
                cp "$dir/side.txt" "$dir/env.txt" "$dir/rss.txt" "$dir/restart.txt" "$dir/devices.txt" "$OUT/cell/$name/" 2>/dev/null
                # and every host's samples where a WAL mode's A/B took them (F138)
                cp "$dir"/samples-*.log.gz "$OUT/cell/$name/" 2>/dev/null
                # and every host's allocator trace where ALLOCTRACE took one (O195, O219), and its faults' trace
                # where FAULTTRACE took one (O222)
                for fe_trace in "$dir"/bursts-*.trace "$dir"/price-*.trace "$dir"/faults-*.trace; do
                    if [ -f "$fe_trace" ]; then gzip -c "$fe_trace" > "$OUT/cell/$name/$(basename "$fe_trace").gz"; fi
                done
                # and its slow hand-off steps and the hosts' huge pages beside them (O222)
                cp "$dir"/steps-*.txt "$dir/hosts-mm.txt" "$OUT/cell/$name/" 2>/dev/null
                gzip -c "$dir/stats.json" > "$OUT/cell/$name/stats.json.gz" ;;
            *-cell | *-restart)
                mkdir -p "$OUT/cell"
                m23_cmd bench slim "$dir" --keep-series rw50/b1/none -o "$OUT/cell/$name.json" > /dev/null || die "$name did not slim" ;;
        esac
    done
    # O151's mixed bench: each side-round's side, times, load and bench output, and every host's samples
    for dir in "$LAB"/captures/mixed-r*/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        mkdir -p "$OUT/mixed/$name"
        cp "$dir/side.txt" "$dir/times.txt" "$dir/drive.json" "$OUT/mixed/$name/" || die "$name has no bench output"
        gzip -c "$dir/load.log" > "$OUT/mixed/$name/load.log.gz"
        gzip -c "$dir/drive.log" > "$OUT/mixed/$name/drive.log.gz"
        cp "$dir"/samples-*.log.gz "$OUT/mixed/$name/" 2>/dev/null
        # and every node's threads at the bench's start and end (O147)
        if [ -f "$dir/threads.txt" ]; then gzip -c "$dir/threads.txt" > "$OUT/mixed/$name/threads.txt.gz"; fi
    done
    # each drivers side's settings beside its capture (item 549's cause, DRIVERS_LEVELS and DRIVERS_DEVICES)
    for levels in "$LAB"/captures/m23-drivers-*-levels.txt; do
        [ -f "$levels" ] || continue
        cp "$levels" "$OUT/m23/"
    done
    # every capture's nodes' threads at its start and end (O147)
    for threads in "$LAB"/captures/*-threads.txt; do
        [ -f "$threads" ] || continue
        mkdir -p "$OUT/threads" && gzip -c "$threads" > "$OUT/threads/$(basename "$threads").gz"
    done
    # what each round's nodes read from NODE_ENV, apart from the captures the report reads
    for env in "$LAB"/captures/m23-*-env.txt; do
        [ -f "$env" ] || continue
        mkdir -p "$OUT/env" && cp "$env" "$OUT/env/"
    done
    # an A/B run's sides, a round each, beside the captures they group (AB_SIDES, REWRITE_ONLY)
    for side in "$LAB"/captures/m23-r*-side.txt; do
        [ -f "$side" ] || continue
        mkdir -p "$OUT/m23" && cp "$side" "$OUT/m23/"
    done
    # a rewrite round's members' figures each second and its nodes' environment (O150)
    for dir in "$LAB"/captures/m23-r*-mem/; do
        [ -d "$dir" ] || continue
        name=$(basename "$dir")
        mkdir -p "$OUT/rewrite/$name"
        cp "$dir/side.txt" "$dir/env.txt" "$dir/stats.json.gz" "$OUT/rewrite/$name/" 2>/dev/null
    done
    for dir in "$LAB"/captures/m23-*/; do
        name=$(basename "$dir")
        # item 359's samples stay under $LAB, the report reading them there; what each round ran
        # with, its scan settings and its hosts' disks, goes beside the captures
        if [ -f "$dir/scans.txt" ]; then
            mkdir -p "$OUT/samples/$name"
            cp "$dir/scans.txt" "$dir/disks.txt" "$OUT/samples/$name/" 2>/dev/null
            # and a round's side, its restart's times (O149), a replay round's settings and each fio's times and figures
            for fe_file in "$dir/side.txt" "$dir/restart.txt" "$dir/devices.txt" "$dir/inventory.yml" "$dir/replay.txt" "$dir"/replay-*.txt "$dir"/fio-*.json; do
                if [ -f "$fe_file" ]; then cp "$fe_file" "$OUT/samples/$name/"; fi
            done
            continue
        fi
        # an idle sample is its own small file, beside the captures it is read with
        if [ -f "$dir/idle.txt" ]; then
            cp "$dir/idle.txt" "$OUT/m23/$name.txt"
            continue
        fi
        [ -f "$dir/bench.json" ] || continue
        case $name in
            m23-drivers-*)
                fe_tree=$(drivers_tree "$(echo "$name" | cut -d- -f3)")
                "$fe_tree/target/deploy/release/tmdb-dataset-loader" bench slim "$dir" -o "$OUT/m23/$name.json" > /dev/null \
                    || die "$name did not slim" ;;
            m23-r*-big | m23-r*-keyword)
                m23_cmd bench slim "$dir" --keep-series rw50/b1/scan -o "$OUT/m23/$name.json" > /dev/null \
                    || die "$name did not slim" ;;
            m23-r*-rewrite)
                # O150's arm keeps its seconds, which its report reads beside the members' figures
                m23_cmd bench slim "$dir" --keep-series rw50/b1/none -o "$OUT/m23/$name.json" > /dev/null \
                    || die "$name did not slim" ;;
            m23-control-*-cell | m23-fall-a | m23-fall-b | m23-r*-replay)
                # item 351's arms and item 359's replay arms keep their seconds too, which their reports read against the samples
                m23_cmd bench slim "$dir" --keep-series rw50/b1/none -o "$OUT/m23/$name.json" > /dev/null \
                    || die "$name did not slim" ;;
            m23-churn-*-churn)
                # the hour's members' samples dropped too, five MiB a size: the report reads the scans either side
                m23_cmd bench slim "$dir" -o "$OUT/m23/$name.json" > /dev/null || die "$name did not slim"
                python3 -I -c 'import json, sys
capture = json.load(open(sys.argv[1]))
for arm in capture["arms"]:
    for run in arm["runs"]:
        run.pop("server_series", None)
json.dump(capture, open(sys.argv[1], "w"), separators=(",", ":"))' "$OUT/m23/$name.json" || die "$name did not slim" ;;
            *) m23_cmd bench slim "$dir" -o "$OUT/m23/$name.json" > /dev/null || die "$name did not slim" ;;
        esac
    done
    ls "$OUT/m23" | wc -l
}

case ${1:-} in
    snapshot) cmd_snapshot ;;
    verify) cmd_verify ;;
    build) cmd_build ;;
    build-drivers) cmd_build_drivers ;;
    check) cmd_check ;;
    data) cmd_data ;;
    rewrite-data) cmd_rewrite_data ;;
    run) cmd_run ;;
    start) cmd_start ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    fetch) cmd_fetch ;;
    *) die "snapshot | build | build-drivers | check | data | rewrite-data | run | start | status | stop | fetch | verify" ;;
esac
