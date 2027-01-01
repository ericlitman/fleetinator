#!/bin/bash
set -euo pipefail

cd "$HOME/../runner"
# Runner.Worker labels its Docker resources with the first six hex digits of the lowercase settings hash.
python3 - <<'PY' > .fleetinator-pickup
import hashlib
from pathlib import Path
settings = Path(".runner").read_bytes().decode("utf-8-sig").lower()
print(hashlib.sha256(settings.encode()).hexdigest()[:6])
PY
