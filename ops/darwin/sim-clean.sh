#!/bin/bash
slot=${CI_SLOT_NAME:-${CI_RUNNER_NAME:?}}
name=ci-$slot

xcrun simctl list devices -j | /usr/bin/python3 -c '
import json, sys
for group in json.load(sys.stdin)["devices"].values():
    for device in group:
        if device["name"] == sys.argv[1]:
            print(device["udid"])' "$name" | while read -r udid; do
    xcrun simctl shutdown "$udid" || true
    xcrun simctl delete "$udid" && echo "sim-clean: deleted $name $udid"
done

simlock=$HOME/.local/bin/simlock
if [[ -x $simlock ]]; then
    "$simlock" status --json | /usr/bin/python3 -c '
import json, sys
for lease in json.load(sys.stdin)["leases"]:
    if lease["id"].startswith(sys.argv[1]):
        print(lease["id"])' "$name-" | while read -r lease; do
        "$simlock" release "$lease" && echo "sim-clean: released $lease"
    done
else
    echo "sim-clean: missing $simlock" >&2
fi
exit 0
