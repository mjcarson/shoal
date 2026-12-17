#!/bin/sh
# one round of I483's lab run: titan stopped for 15 s under an attached rw50 load on the side cluster
# i483, then started again by a side's own `reconfigure --force titan`, which takes a down node it
# names as a repair (Resolved #136) and waits on it as an upgrade does. A restart alone keeps titan
# down about 4 s, and it was caught up by the first poll either build judges (the first trial)
# usage: side.sh before|after <round>
REPO=/home/mcarson/projects/claude/shoal
LAB=$REPO/target/lab/i483
OUT=${OUT:-$REPO/../shoal-benchmarks/shoal-spike-scan/results/i483}
side=$1; round=$2
case $side in before|after) ;; *) echo "usage: side.sh before|after <round>"; exit 2;; esac
[ -n "$round" ] || { echo "usage: side.sh before|after <round>"; exit 2; }
# one load for both sides, since the bench's load is the same at both commits; the wait is the side's
LOAD=$LAB/after/release/tmdb-dataset-loader
WAIT=$LAB/$side/release/tmdb-dataset-loader
export SHOAL_BIN_DIR=$LAB/bin SHOAL_DEPLOY_HOME=$LAB/state
# the load runs in the after side's worktree, a clean tree the capture's provenance can name
cd $REPO/../shoal-i483-after/examples/tmdb_dataset || exit 1
mkdir -p $OUT $LAB/captures
log=$OUT/$side-$round
# every line of the load and the wait stamped with the wall clock, to place titan's return on the arm's
stamp() { while IFS= read -r line; do printf '%s %s\n' "$(date +%T.%3N)" "$line"; done; }
# the attached load: rw50 at 16 a bundle, 20,000 rows preloaded, a 5 s warmup and 90 s measured
$LOAD bench run -i $LAB/lab.yml --attach --yes-write --dataset /home/mcarson/datasets/tmdb \
    --workloads rw50 --bundles 16 --duration 90 --warmup 5 --runs 1 --preload 20000 \
    --label i483-$side-$round --out $LAB/captures/$side-$round 2>&1 | stamp > $log-load.log &
load=$!
# 10 s into its measured window, the arm's 15th second
until grep -qE ' +(1[5-9]|[2-9][0-9])s measure' $log-load.log; do
    kill -0 $load 2>/dev/null || { echo "the load ended before its 15th second" >> $log-load.log; exit 1; }
    sleep 0.2
done
# titan's node of this cluster alone stopped, never its tmdb node, and kept down 15 s
{ echo "stopping titan's shoal-i483"; ssh titan 'sudo -n systemctl stop shoal-i483.service' 2>&1;
  echo "titan's shoal-i483 is $(ssh titan 'systemctl is-active shoal-i483.service')"; } | stamp > $log-reconfigure.log
sleep 15
# titan restarted and waited on by the side's own build, every line stamped
(cd $REPO/../shoal-i483-$side/examples/tmdb_dataset && $WAIT reconfigure -i $LAB/lab.yml --force titan) 2>&1 \
    | stamp >> $log-reconfigure.log
# and the load to its end
wait $load
echo "the load's pipe ended" | stamp >> $log-load.log
