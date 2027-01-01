#!/bin/bash
set -euo pipefail

if [[ -f .fleetinator-pickup ]]; then
    label=$(<.fleetinator-pickup)
    [[ "$label" =~ ^[0-9a-f]{6}$ ]]
    docker ps -aq --filter "label=$label" | xargs -r docker rm -f -v
    docker network ls -q --filter "label=$label" | xargs -r docker network rm
fi
rm -f .runner .credentials .credentials_rsaparams .fleetinator-pickup
if [[ "${1:-}" == prepare ]]; then
    if [[ -d _work ]]; then find _work -depth -delete; fi
    if [[ -d _diag ]]; then find _diag -depth -delete; fi
    exit 0
fi
printf '%s %s\n' "${CI_WORKER_ID:?}" "${INVOCATION_ID:?}" > .fleetinator-clean
chmod 0644 .fleetinator-clean
