#!/bin/bash
set -euo pipefail

if [[ $# -eq 1 && $1 == check ]]; then
    type mount umount install > /dev/null
    exit
fi
if [[ $# -ne 2 || ! $2 =~ ^[a-zA-Z0-9][a-zA-Z0-9-]*$ ]]; then
    echo "usage: $0 check | mount <id> | umount <id>" >&2
    exit 64
fi

volume=/home/fleetinator-sandboxes/$2
case $1 in
    mount)
        mount -o loop,nodev,nosuid "$volume.img" "$volume/mnt"
        install -d -m 0755 "$volume/mnt/unfret"
        install -d -m 1777 "$volume/mnt/tmp" "$volume/mnt/var-tmp"
        ;;
    umount) umount "$volume/mnt" ;;
    *) exit 64 ;;
esac
