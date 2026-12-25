#!/bin/sh
# Start inproc.sh on a lab host in a unit of its own: its tmdb node stopped and its governor at performance while it runs, and
# both put back by ExecStopPost, however the unit ends. Run on the host itself.
#
# Usage: lab.sh <out> <pairs> <sides>
set -eu
sudo systemd-run --unit=shoal-group-counts --collect --uid="$(id -un)" -p LimitMEMLOCK=infinity -p LimitNOFILE=524288 \
    -p "ExecStartPre=+/usr/bin/systemctl stop shoal-tmdb" \
    -p "ExecStartPre=+/usr/bin/cpupower frequency-set -g performance" \
    -p "ExecStopPost=+/usr/bin/cpupower frequency-set -g schedutil" \
    -p "ExecStopPost=+/usr/bin/systemctl start --no-block shoal-tmdb" \
    -p "StandardOutput=append:/var/tmp/group-counts/$1.log" -p "StandardError=append:/var/tmp/group-counts/$1.log" \
    /bin/sh /var/tmp/group-counts/inproc.sh "$1" "$2" "$3"
