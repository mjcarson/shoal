#!/bin/sh
# one side of I379's lab run: a kill of titan beside an rw50 load on the side cluster i379-bench
# usage: side.sh before|after [--dry-run]
REPO=/home/mcarson/projects/claude/shoal
LAB=$REPO/target/lab/i379
side=$1; shift
cd $REPO/../shoal-i379-$side/examples/tmdb_dataset || exit 1
mkdir -p $LAB/bin $LAB/state $LAB/captures
SHOAL_BIN_DIR=$LAB/bin SHOAL_DEPLOY_HOME=$LAB/state \
    $LAB/$side/release/tmdb-dataset-loader bench run -i $LAB/lab.yml --dataset /home/mcarson/datasets/tmdb \
    --workloads rw50 --bundles 16 --events kill --victim titan \
    --duration 60 --warmup 5 --event-at 20 --restart-at 45 --event-timeout 300 --runs 2 --preload 20000 \
    --allow-neighbours --label i379-$side --out $LAB/captures "$@"
