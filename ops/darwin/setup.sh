#!/bin/bash
set -euo pipefail

version=2.339.1
digest=7858ee3f0b31047857e4d2a5ab1858ac57dc585152033cc3c806434376826962

if [[ $# -ne 2 || ! $1 =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ || ! $2 =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: $0 <fleet-host> <slots>" >&2
    exit 64
fi
if [[ $(id -un) != ericlitman || $(uname -m) != arm64 ]]; then
    echo "run as ericlitman on Apple silicon" >&2
    exit 1
fi
host=$1 slots=$2
uid=$(id -u)
launchctl print "gui/$uid" >/dev/null
cd "$(dirname "$0")"
umask 077

volume=/Volumes/CI
if [[ ! -d $volume ]]; then
    container=$(diskutil info -plist / | plutil -extract APFSContainerReference raw -)
    sudo diskutil apfs addVolume "$container" APFS CI
fi
[[ $(diskutil info -plist "$volume" | plutil -extract MountPoint raw -) == "$volume" ]]
sudo diskutil enableOwnership "$volume"
sudo mdutil -i off "$volume"
sudo mkdir -p "$volume/.fseventsd"
sudo touch "$volume/.metadata_never_index" "$volume/.fseventsd/no_log"
sudo xattr -w com.apple.metadata:com_apple_backup_excludeItem com.apple.backupd "$volume"
sudo mkdir -p "$volume/fleetinator" "$volume/slots"
sudo chown "$uid" "$volume/fleetinator" "$volume/slots"
install -m 0755 sim-clean.sh fleetinator-ci-pickup.sh "$volume/fleetinator/"

locks=$HOME/.local/state/fleetinator/slot-locks
agents=$HOME/Library/LaunchAgents
mkdir -p "$locks" "$agents"
archive=actions-runner-osx-arm64-$version.tar.gz
package=$volume/fleetinator/$archive

setup_slot() {
    local k=$1 slot=$volume/slots/$1 label=com.mobilyze.fleetinator.ci-slot.$1
    local runner=$slot/runner plist=$agents/$label.plist
    /usr/bin/python3 -c '
import fcntl, sys
try:
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(75)
' || {
        [[ $? == 75 ]] || exit 1
        echo "slot $k busy, skipping"
        return
    }
    mkdir -p "$runner"
    if [[ ! -x $runner/bin/Runner.Listener || ! -f $runner/.fleetinator-version || $(<"$runner/.fleetinator-version") != "$version" ]]; then
        if [[ ! -f $package ]]; then
            curl -fsSL -o "$package.tmp" "https://github.com/actions/runner/releases/download/v$version/$archive"
            echo "$digest  $package.tmp" | shasum -a 256 -c -
            mv "$package.tmp" "$package"
        fi
        echo "$digest  $package" | shasum -a 256 -c -
        tar -xzf "$package" -C "$runner"
        echo "$version" > "$runner/.fleetinator-version"
    fi
    cat > "$plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key><string>$label</string>
    <key>ProgramArguments</key>
    <array>
        <string>$HOME/.local/bin/fleetinator</string>
        <string>ci-slot</string>
        <string>$k</string>
    </array>
    <key>RunAtLoad</key><false/>
    <key>KeepAlive</key><false/>
    <key>LimitLoadToSessionType</key><string>Aqua</string>
    <key>ProcessType</key><string>Interactive</string>
    <key>LowPriorityIO</key><false/>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key><string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
        <key>LANG</key><string>en_US.UTF-8</string>
        <key>DEVELOPER_DIR</key><string>/Applications/Xcode.app/Contents/Developer</string>
        <key>CI_RUNNER_NAME</key><string>$host-slot-$k</string>
        <key>CI_SLOT_NAME</key><string>$host-slot-$k</string>
    </dict>
    <key>StandardOutPath</key><string>$slot/runner.log</string>
    <key>StandardErrorPath</key><string>$slot/runner.log</string>
</dict>
</plist>
PLIST
    plutil -lint -s "$plist"
    if ! launchctl print "gui/$uid/$label" >/dev/null 2>&1; then
        launchctl bootstrap "gui/$uid" "$plist"
    fi
}

for ((k=1; k<=slots; k++)); do
    setup_slot "$k" 9>>"$locks/ci-macos-$k.lock"
done

PATH=/opt/homebrew/bin:$PATH tailscale serve --bg --https=8326 http://127.0.0.1:8326
