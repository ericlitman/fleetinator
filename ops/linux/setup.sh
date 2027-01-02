#!/bin/bash
set -euo pipefail

version=2.339.1
digest=54f810059f43463d2caf9d57fec2fc04fab8f57fd207c6d77be57ff7f07ba11f

if [[ $(uname -m) != x86_64 ]]; then
    echo "$0 requires an x86_64 host" >&2
    exit 1
fi

if [[ $# -ne 2 || $EUID -ne 0 ]]; then
    echo "usage: sudo $0 <agent-user> <slots>" >&2
    exit 64
fi
agent=$1 slots=$2
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -r "$work"' EXIT

curl -fsSL -o "$work/runner.tar.gz" "https://github.com/actions/runner/releases/download/v$version/actions-runner-linux-x64-$version.tar.gz"
echo "$digest  $work/runner.tar.gz" | sha256sum -c --quiet

install -d -m 0755 /usr/local/libexec /var/lib/fleetinator /var/lib/fleetinator/ci-slots
install -m 0644 ci.slice ci-runners.slice fleetinator-ci-slot@.service /etc/systemd/system/
install -m 0755 fleetinator-ci-*.sh /usr/local/libexec/
echo "d /run/fleetinator-ci 0700 $agent - -" > /etc/tmpfiles.d/fleetinator-ci.conf
systemd-tmpfiles --create /etc/tmpfiles.d/fleetinator-ci.conf

for k in $(seq "$slots"); do
    user=runner-$k slot=/var/lib/fleetinator/ci-slots/$k unit=fleetinator-ci-slot@$k.service
    if systemctl is-active --quiet "$unit"; then
        echo "$unit is running" >&2
        exit 1
    fi
    getent group "$user" > /dev/null || groupadd --system "$user"
    id "$user" > /dev/null 2>&1 || useradd --system --gid "$user" --home-dir "$slot/home" --shell /usr/sbin/nologin "$user"
    usermod -aG docker "$user"
    install -d -m 0755 "$slot"
    install -d -m 0755 -o "$user" -g "$user" "$slot/runner"
    install -d -m 0700 -o "$user" -g "$user" "$slot/home"
    tar -xzf "$work/runner.tar.gz" -C "$slot/runner"
    chown -R "$user:$user" "$slot/runner"
    printf '%s\n' "$version" > "$slot/runner/.fleetinator-version"
    for action in start stop; do
        echo "$agent ALL=(root) NOPASSWD: /usr/bin/systemctl $action --no-block $unit"
    done >> "$work/sudoers"
done
visudo -cqf "$work/sudoers"
install -m 0440 "$work/sudoers" /etc/sudoers.d/fleetinator-ci
systemctl daemon-reload
