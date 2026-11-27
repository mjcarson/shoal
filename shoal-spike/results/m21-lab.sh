#!/bin/sh
# F93 on the lab: the devices of the side cluster `m21`, small enough that a pool fills
# (`docs/src/features/operations-and-the-real-cluster.md#on-the-lab`). Each host gets three XFS
# images of $SIZE, each mounted through a loop device at /m21/dN with the pool's directory in it,
# owned by the node's user: d0 and d1 are the inventory's devices, and d2 is the disk runbook 17
# adds. europa's images are on the Optane, titan's and hyperion's on /xfs. Run from the repository
# root on europa:
#
#   sh shoal-spike/results/m21-lab.sh setup       # the images, mounted, and their directories
#   sh shoal-spike/results/m21-lab.sh status      # what each host has of it
#   sh shoal-spike/results/m21-lab.sh empty N     # wipe one device's directory, as a new disk is
#   sh shoal-spike/results/m21-lab.sh teardown    # everything setup made, gone
#   sh shoal-spike/results/m21-lab.sh verify      # each host as it was found
#
# Nothing is written to /etc/fstab: a host that reboots comes up without the images, and its node
# finds its devices' directories missing and reports them failed. Every change to a host is
# appended to m21-host-changes.txt. setup makes filesystems only on the images it creates, and
# refuses an image that exists.
set -u

DIR=shoal-spike/results
# raw data goes to the sibling repository ../shoal-benchmarks at the same path (CLAUDE.md, "Benchmark data")
DATA=${DATA:-../shoal-benchmarks/$DIR}
CHANGES=$DATA/m21-host-changes.txt
HOSTS=${HOSTS:-europa titan hyperion}
SIZE=${SIZE:-4G}
DEVICES=${DEVICES:-0 1 2}
# the directory the m21 inventory names on each device
POOL_DIR=shoal-m21-pool
# the user the nodes run as
OWNER=${OWNER:-shoal}

# run a script on a host under sh, the script on stdin so no login shell gives its words a meaning;
# europa is this host
on() {
    host=$1
    shift
    if [ "$host" = "europa" ]; then
        printf '%s\n' "$*" | sh -s
    else
        printf '%s\n' "$*" | ssh -o BatchMode=yes "$host" sh -s
    fi
}

# record a change to a host, with when it was made
changed() {
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $1: $2" >> "$CHANGES"
}

# where a host keeps its images
images_of() {
    case $1 in
        europa) echo /optane ;;
        *) echo /xfs ;;
    esac
}

# make a host's images, mount each and make its pool directory
setup_host() {
    host=$1
    store=$(images_of "$host")
    for n in $DEVICES; do
        img=$store/shoal-m21-d$n.img
        mnt=/m21/d$n
        on "$host" "set -e
            test ! -e $img || { echo '$img exists; refusing'; exit 1; }
            sudo -n fallocate -l $SIZE $img
            sudo -n mkfs.xfs -q $img
            sudo -n mkdir -p $mnt
            sudo -n mount -o loop $img $mnt
            sudo -n mkdir -p $mnt/$POOL_DIR
            sudo -n chown $OWNER:$OWNER $mnt/$POOL_DIR" || return 1
        changed "$host" "fallocate $SIZE $img, mkfs.xfs on it, mkdir $mnt, mount -o loop, mkdir and chown $OWNER $mnt/$POOL_DIR"
    done
}

# unmount and remove a host's images
teardown_host() {
    host=$1
    store=$(images_of "$host")
    for n in $DEVICES; do
        img=$store/shoal-m21-d$n.img
        mnt=/m21/d$n
        on "$host" "if mountpoint -q $mnt; then sudo -n umount $mnt; fi
            sudo -n rmdir $mnt 2>/dev/null || true
            sudo -n rm -f $img"
        changed "$host" "umount $mnt, rmdir it, rm $img"
    done
    on "$host" "sudo -n rmdir /m21 2>/dev/null || true"
}

# what a host has of the setup
status_host() {
    host=$1
    store=$(images_of "$host")
    echo "== $host"
    for n in $DEVICES; do
        on "$host" "img=$store/shoal-m21-d$n.img; mnt=/m21/d$n
            if [ -e \$img ]; then echo \"\$img present\"; else echo \"\$img absent\"; fi
            if mountpoint -q \$mnt; then df -h \$mnt | tail -1; ls -ld \$mnt/$POOL_DIR 2>/dev/null; else echo \"\$mnt not mounted\"; fi"
    done
}

# wipe one device's pool directory on a host, as a new disk fitted at its path is empty
empty_device() {
    host=$1
    n=$2
    mnt=/m21/d$n
    on "$host" "set -e
        mountpoint -q $mnt
        sudo -n rm -rf $mnt/$POOL_DIR
        sudo -n mkdir -p $mnt/$POOL_DIR
        sudo -n chown $OWNER:$OWNER $mnt/$POOL_DIR" || return 1
    changed "$host" "emptied $mnt/$POOL_DIR, as a new disk at its path"
}

case ${1:-} in
    setup)
        for host in $HOSTS; do setup_host "$host" || exit 1; done
        ;;
    status)
        for host in $HOSTS; do status_host "$host"; done
        ;;
    empty)
        # empty <host> <device>
        empty_device "${2:?a host}" "${3:?a device number}"
        ;;
    teardown)
        for host in $HOSTS; do teardown_host "$host"; done
        ;;
    verify)
        # nothing setup made is left on any host
        left=0
        for host in $HOSTS; do
            store=$(images_of "$host")
            found=$(on "$host" "ls $store/shoal-m21-d*.img 2>/dev/null; mount | grep ' /m21/' || true")
            if [ -n "$found" ]; then echo "$host still has: $found"; left=1; fi
        done
        [ $left -eq 0 ] && echo "every host is as it was found"
        exit $left
        ;;
    *)
        echo "usage: $0 setup|status|empty <host> <n>|teardown|verify"
        exit 2
        ;;
esac
