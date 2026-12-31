# run-these in this repository

## Setup

Run `go mod download` in every new worktree.

## Gate

Run the gate on a committed tree:

```sh
test -z "$(gofmt -l .)" && golangci-lint run && CGO_ENABLED=0 go test ./...
```

## Live proof

- Build `fleetinator` with `CGO_ENABLED=0` for `linux/amd64` and `darwin/arm64` as affected by the ticket.
- Deploy updated services to `x11` and canary host(s) when the ticket changes runtime behavior, verify `/health` and `/v1/status` live, and verify backup/restore or end-to-end workload flows matching the ticket's acceptance criteria.

## Review and merge

Follow `AGENTS.md`. Open PRs ready for review with `Linear: MOB-<n>`. Mergify merges once `format`, `lint`, `test`, and `Unfret` (`unfret-eal`) pass.

## Deploy or release

Deploy built binaries to `~/.local/bin/fleetinator` on target hosts and restart `fleetinator-server.service` (`x11`) or `fleetinator-agent` (`systemd` on Linux, `launchd` on macOS).

## Ticket states after merge

Linear team `MOB`. Keep a merged PR's issue In Review until live deploy and live proof pass, then move it to Done with `linear-pp-cli issues edit MOB-<n> --state-name Done --agent`.

## Closeout

Records go in `~/projects/docs/projects/fleetinator/records/<YYYY-MM-DD>-<ticket>/`.
