#!/bin/bash
set -euo pipefail

if [[ $# -ne 1 || $EUID -ne 0 || $(uname -m) != x86_64 ]]; then
    echo "usage on x86_64: sudo $0 <agent-user>" >&2
    exit 64
fi

agent=$1
version=20261221.0
digest=d0c91b4fc45192c864f18097fbe455f475c7841c361fa1509686769693525e5eb4f3d30e1ddebc2fa3bd49aca3b9ef954c2459c108c12a290df95ba237db116f
runtime=/usr/local/libexec/fleetinator/gvisor-$version
canary=alpine@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -r "$work"' EXIT

curl -fsSL -o "$work/gvisor.tar.zstd" "https://storage.googleapis.com/gvisor/releases/release/$version/x86_64/gvisor.tar.zstd"
echo "$digest  $work/gvisor.tar.zstd" | sha512sum -c --quiet
tar --zstd -xf "$work/gvisor.tar.zstd" -C "$work" runsc gvisor-bin
install -d -m 0755 "$runtime/gvisor-bin" /etc/docker
install -m 0755 "$work/runsc" "$runtime/"
install -m 0755 "$work"/gvisor-bin/* "$runtime/gvisor-bin/"

install -m 0755 fleetinator-sandbox-volume.sh /usr/local/libexec/
echo "$agent ALL=(root) NOPASSWD: /usr/local/libexec/fleetinator-sandbox-volume.sh" > "$work/sudoers"
visudo -cqf "$work/sudoers"
install -m 0440 "$work/sudoers" /etc/sudoers.d/fleetinator-unfret

install -m 0644 unfret-sandboxes.slice /etc/systemd/system/
systemctl daemon-reload
install -d -m 0700 -o "$agent" /home/fleetinator-sandboxes
if [[ $(stat -f -c %T /home/fleetinator-sandboxes) == btrfs ]]; then
    chattr +C /home/fleetinator-sandboxes
fi
echo "d /run/fleetinator-unfret 0700 $agent - -" > /etc/tmpfiles.d/fleetinator-unfret.conf
systemd-tmpfiles --create /etc/tmpfiles.d/fleetinator-unfret.conf

daemon=/etc/docker/daemon.json
if [[ -f $daemon ]]; then
    cp "$daemon" "$work/current.json"
else
    echo '{}' > "$work/current.json"
fi
jq -e --arg path "$runtime/runsc" '.runtimes["runsc-unfret"] = {path: $path, runtimeArgs: ["--network=none", "--host-uds=all", "--overlay2=root:memory"]}' "$work/current.json" > "$work/daemon.json"
if ! cmp -s "$work/daemon.json" "$daemon"; then
    dockerd --validate --config-file "$work/daemon.json"
    install -m 0600 "$work/daemon.json" "$daemon"
    systemctl restart docker
fi
docker image inspect "$canary" >/dev/null 2>&1 || docker pull "$canary"
echo 'Tag each local runner image unfret-linux:<rev> for template unfret-linux@<rev>.'
