#!/bin/bash
set -euo pipefail

label=$(cat .fleetinator-pickup 2>/dev/null || true)
rm -f .runner .credentials .credentials_rsaparams
if [[ "$label" =~ ^[0-9a-f]{6}$ ]]; then
    docker ps -aq --filter "label=$label" | xargs -r docker rm -f -v
    docker network ls -q --filter "label=$label" | xargs -r docker network rm
fi
rm -f .fleetinator-pickup
if [[ "${1:-}" == stop ]]; then exit 0; fi
for dir in _work _diag; do
    if [[ -d $dir ]]; then find "$dir" -depth -delete; fi
done
