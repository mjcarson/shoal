#!/bin/bash
# Run runs.sh in a unit of its own on europa: the three hosts' tmdb nodes stopped and their governors at performance, and both put back by
# ExecStopPost, however the unit ends. reef.service is left running, on its own core. Run on europa, from the lab's directory.
#
# Usage: lab.sh <narrow rows> <wide rows> <disk narrow rows> <disk wide rows> <pairs>
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
for host in europa titan hyperion; do
    on=; [ "$host" = europa ] || on="ssh $host"
    $on cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor > "$HERE/governor-$host"
done
cat > "$HERE/hold.sh" <<'EOF'
#!/bin/bash
set -eu
for host in europa titan hyperion; do
    on=; [ "$host" = europa ] || on="ssh $host"
    $on sudo systemctl stop shoal-tmdb
    $on sudo cpupower frequency-set -g performance > /dev/null
done
EOF
sudo systemd-run --unit=shoal-import-pace --collect --uid="$(id -un)" -p "Environment=HOME=$HOME" -p "Environment=PATH=$PATH" -p "Environment=LOG=${LOG:-}" \
    -p LimitMEMLOCK=infinity -p LimitNOFILE=524288 -p TimeoutStartSec=300 -p TimeoutStopSec=600 \
    -p "ExecStartPre=/bin/bash $HERE/hold.sh" -p "ExecStopPost=/bin/bash $HERE/restore.sh" \
    -p "StandardOutput=append:$HERE/lab.log" -p "StandardError=append:$HERE/lab.log" \
    /bin/bash -c "bash $HERE/runs.sh fast $1 $2 $5; bash $HERE/runs.sh disk $3 $4 $5"
