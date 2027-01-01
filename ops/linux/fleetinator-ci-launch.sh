#!/bin/bash
set -euo pipefail

export ACTIONS_RUNNER_HOOK_JOB_STARTED=/usr/local/libexec/fleetinator-ci-pickup.sh
ACTIONS_RUNNER_INPUT_JITCONFIG=$(<"$CREDENTIALS_DIRECTORY/jitconfig")
export ACTIONS_RUNNER_INPUT_JITCONFIG
exec ./bin/Runner.Listener run
