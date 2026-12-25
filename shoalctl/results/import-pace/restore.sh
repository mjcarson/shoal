#!/bin/bash
# Take the side clusters off the hosts and put back what lab.sh held, however the runs ended
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE"
export SHOAL_DEPLOY_HOME=$HERE/state SHOAL_BIN_DIR=$HERE/bin
for kind in fast disk; do
    # only one that this lab made and has not taken down
    [ ! -d "state/import-$kind" ] || bin/loader-B destroy -i "$kind.yml" --yes || true
done
for host in europa titan hyperion; do
    on=; [ "$host" = europa ] || on="ssh $host"
    was=$(cat "governor-$host" 2>/dev/null || echo schedutil)
    $on sudo cpupower frequency-set -g "$was" > /dev/null
    $on sudo systemctl start shoal-tmdb
    root=/xfs; [ "$host" = europa ] && root=/optane
    # emptied by the destroy, and kept if it was not
    $on sudo rmdir $root/shoal-import-fast-pool $root/shoal-import-disk-pool 2> /dev/null || true
    echo "$host: $($on systemctl is-active shoal-tmdb), governor $was"
done
