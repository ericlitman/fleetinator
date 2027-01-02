# fleetinator

Unified fleet host-allocator, 5-second telemetry plane, and worker supervisor for mixed macOS and Linux fleets.

## Build

`fleetinator` builds with `CGO_ENABLED=0` using pure-Go SQLite (`modernc.org/sqlite`):

```sh
CGO_ENABLED=0 go build .
```

## Subcommands

- `fleetinator server --hosts <hosts.json> --tokens <tokens.json> [--aging-rate <levels per second>] [--scalesets <scalesets.json>] [--webhook-listen <loopback address>]`
- `fleetinator agent --host <name> --server <url> --token-file <host.token> [--simlock <path>] [--listen <loopback address>]`
- `fleetinator status --server <url> --token-file <operator.token> [--json]`
- `fleetinator pick --workload <kind> [--server <url>] [--token-file <path>] [--cpu <cores>] [--mem <gb>] [--slot-kind <kind>] [--sim-user <user>] [--retained-host <host>] [--os any|linux|darwin] [--json]`
- `fleetinator decisions [--host <host>] [--limit <n>] [--json]`
- `fleetinator drain <host> [--reason <text>]`
- `fleetinator undrain <host>`
- `fleetinator worker force-release <worker-id> [--reason <text>]`
- `fleetinator backup --out <backup.db>`
- `fleetinator hosts validate --file <hosts.json>`
- `fleetinator hosts export --file <hosts.json> --format workflow-hosts|data-retention`

`pick` uses `--server`, then `FLEETINATOR_SERVER`, then `https://x11.tail062eee.ts.net:8325`. Without `--token-file`, it reads `~/.config/fleetinator/operator.token` and falls back to `~/.config/fleetinator/token` only if the operator file is absent.

`decisions`, `drain`, `undrain` and `worker force-release` take `--server <url>` and `--token-file <operator.token>`, like `status`.

The agent reports every 5 seconds. The server reads `hosts.json` and `tokens.json` at startup.

The `data-retention` export includes each host’s `os` (`linux` or `darwin`). The `workflow-hosts` export preserves each provider’s account order.

## Fleet health

The server checks health every five seconds. Supply `HARK_INFRA_WEBHOOK_URL`, `HARK_INFRA_ONCALL_GROUP_ID` and `POSTHOG_PROJECT_TOKEN` in its environment. Authenticated `GET /v1/status` and `fleetinator status --json` show open Hark keys in `alerts.open` and the most recent send failure in `alerts.lastSendError`.

| Hark key | Condition |
| --- | --- |
| `fleetinator:pool-empty:<kind>` | No always-on host can serve one of the scale sets or Unfret requests in the pool. Busy hosts still count. |
| `fleetinator:agent-silent:<host>` | An always-on agent has no fresh report. |
| `fleetinator:scaleset-deaf:<set>` | Five minutes have passed without a successful poll since opening or polling began. |
| `fleetinator:disk-low:<host>` | A fresh report from an always-on host shows a volume below 40 GiB. A missing disk report or low volume pauses recovery. |

The infrastructure route gets a low-urgency page after one continuous minute of trouble and a reminder after four hours open. Five continuous healthy minutes resolve the key, including after a server restart.

PostHog receives `fleetinator_placement_decision` for new decisions, `fleetinator_scaleset_scale` for scale changes, `fleetinator_orphan_reap` for worker and sandbox cleanup, and `fleetinator_agent_health` on transitions and every five minutes. Use the last event for a missing-data alert. Events disable person profiles.

To send a **real page** for an isolated pool, run `FLEETINATOR_HARK_DRILL=1 secrets-run agent-tooling studio2 -- go test -count=1 -v -run '^TestHarkDrill$' ./internal/health`. The drill also requires `HARK_AGENT_TOKEN` and `~/projects/internal-ops/data-retention/hark`. It checks delivery, deduplication after restart and automatic resolution after undrain.

## Placement API

Placement requests require the operator token with two exceptions. `pick` also accepts the token of any host in `hosts.json`, including hosts with zero weight. `confirm-exit` requires the token of the worker's host.

| Request | Effect |
| --- | --- |
| `POST /v1/reservations` | Places, queues, overflows or rejects a request |
| `GET /v1/reservations/{id}` | Returns the current reservation |
| `POST /v1/reservations/{id}/release` | Cancels a pending reservation or releases its assignment. Repeating the request is safe |
| `POST /v1/assignments/batch` | Places T3 deliveries in one dispatch pass and returns one outcome per delivery in request order |
| `POST /v1/assignments/{id}/heartbeat` | Keeps a `heartbeat` assignment active |
| `POST /v1/assignments/{id}/release` | Releases an assignment, or starts draining its worker |
| `POST /v1/workers/{id}/confirm-exit` | Frees a worker slot after exit and cleanup. HTTP `404` means that the server holds no such worker, so the host frees its own slot |
| `POST /v1/workers/{id}/force-release` | Frees a worker slot without host confirmation |
| `POST /v1/pick` | Previews placement after every queued request and records nothing. Only placed T3 requests return `t3Target`, including `projectPath` and, when reported, `projectId` |
| `POST /v1/hosts/{host}/drain`, `/undrain` | Stops or allows new placements on a host |
| `GET /v1/decisions?host=&workloadKind=&limit=` | Returns the placement audit log |

A reservation request looks like this:

```json
{"idempotencyKey": "run-42", "workloadKind": "run-these", "basePriority": 4, "cpuCores": 4, "memGb": 8, "worktreePath": "/home/me/worktrees/run-42", "os": "any"}
```

- `os` defaults to `any`. The scheduler tries always-on Linux hosts first, then always-on Macs. With `overflow: "cloud"`, it overflows instead of using a Mac. Set `os` to `linux` or `darwin` to require that OS.
- Laptops come last and require `allowLaptop: true`. A `retainedHost` pins the request to that host regardless of tier.
- `excludeHosts` lists host names to skip. A Mac review that excludes every eligible host returns `rejected`.
- `basePriority` is `1` (highest) to `5`. A queued request gains `--aging-rate` levels per second, one level per minute by default.
- `idempotencyKey` returns the stored reservation on every replay, including `failed` and `overflowed` ones. Reusing a key with a different request returns HTTP `409`. Use a new key to try a failed request again.
- A request with `slotKind` defaults to `worker-backed`. It becomes `unknown` when its host stops reporting, and only `confirm-exit`, a host reboot or `force-release` frees its slot. Until then, `release` returns HTTP `409`.
- A request without `slotKind` defaults to `heartbeat`, which becomes `unknown` after 60 seconds without a heartbeat. It can also use `t3-run-verified`, which never expires.
- An `unfret-mac` slot requires a free heavy-run-turn slot and also accepts `lifecycle: "heartbeat"`. After expiry, a fresh, successful heavy-slot probe sampled after the deadline frees the lease if no `unfret-mac-worker` holds a slot.
- A host with `unknown` work keeps that capacity reserved and takes no new placements.

A batch identifies each delivery by repository, lineage and generation. Replay a queued delivery with the same batch and delivery keys to retrieve its assignment. A retained delivery waits for load to fall on its pinned host. A missing checkout, provider or full-access link fails that delivery independently. Release the assignment when the delivery returns normally. After cancellation, the controller agent checks the delivery and its descendants before freeing capacity.

## Authentication and limits

- `server` requires `--tokens`. `tokens.json` maps each registered host name to its bearer token for `POST /v1/telemetry/{host}`, `pick` and worker exit confirmation. The reserved key `"operator"` holds the operator bearer token.
- `agent` and all operator commands except `pick` require `--token-file`, a file that holds one token.
- `tokens.json` and token files must be owned by the user that runs `fleetinator`, with mode `0600`. The directory of `tokens.json` must have the same owner and mode `0700`.
- `agent` and the operator commands send tokens only to an `https://` URL or to `http://` with a loopback IP address, such as `http://127.0.0.1:8325`. They reject `http://localhost`, URLs with embedded credentials, and HTTP redirects.
- The server rejects request bodies larger than 4 MiB with HTTP `413`.

## Deploy the server

`fleetinator server` speaks plain HTTP. Keep it on `127.0.0.1:8325` and terminate TLS in front of it with Tailscale Serve or another TLS reverse proxy, so that `https://<server-host>:8325` forwards to `http://127.0.0.1:8325`:

```sh
tailscale serve --bg --https=8325 http://127.0.0.1:8325
```

On Linux, save this unit as `~/.config/systemd/user/fleetinator-server.service`:

```ini
[Unit]
Description=fleetinator server

[Service]
ExecStart=%h/.local/bin/fleetinator server --tokens %h/.config/fleetinator/tokens.json
Restart=always

[Install]
WantedBy=default.target
```

Start it, and let it run without a login session:

```sh
systemctl --user daemon-reload
systemctl --user enable --now fleetinator-server
loginctl enable-linger
```

Check changes to `hosts.json` with `fleetinator hosts validate`. Apply changes to `hosts.json` or `tokens.json` with `systemctl --user restart fleetinator-server`.

## Deploy an agent

On Linux, use the same unit as `fleetinator-agent.service` with this command:

```ini
ExecStart=%h/.local/bin/fleetinator agent --host <name> --server https://<server-host>:8325 --token-file %h/.config/fleetinator/token
```

On macOS, save this file as `~/Library/LaunchAgents/fleetinator-agent.plist`. Replace `USER`, `HOST` and `SERVER_HOST`. launchd does not expand `~`, so use absolute paths:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>fleetinator-agent</string>
  <key>ProgramArguments</key>
  <array>
    <string>/Users/USER/.local/bin/fleetinator</string>
    <string>agent</string>
    <string>--host</string>
    <string>HOST</string>
    <string>--server</string>
    <string>https://SERVER_HOST:8325</string>
    <string>--token-file</string>
    <string>/Users/USER/.config/fleetinator/token</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ProcessType</key>
  <string>Interactive</string>
  <key>LowPriorityIO</key>
  <false/>
  <key>StandardErrorPath</key>
  <string>/Users/USER/Library/Logs/fleetinator-agent.log</string>
</dict>
</plist>
```

Create the log file with mode `0600`, then load the agent:

```sh
install -m 600 /dev/null ~/Library/Logs/fleetinator-agent.log
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/fleetinator-agent.plist
```

## Run GitHub Actions jobs on Linux and macOS

Each job gets a new runner in a free slot. Restrict the runner group to trusted repositories. Linux jobs have Docker access and macOS jobs run as the logged-in desktop user.

1. Install the slots on each host. Use the registry host name for `<host>`.

   - On x86_64 Linux with Docker, run `sudo ops/linux/setup.sh "$USER" 2`, then `tailscale serve --bg --https=8326 http://127.0.0.1:8326`. Set `containers` to `true` and `ciSlots` to `{"ci-linux": 2}` in `hosts.json`.
   - On Apple silicon, sign in to the desktop as `ericlitman` with Xcode, Tailscale and `~/.local/bin/simlock` installed. Run `ops/darwin/setup.sh <host> 3`. It creates an uncapped APFS volume if `/Volumes/CI` is missing, preserves existing quotas, installs one LaunchAgent per slot and configures Tailscale Serve. Set `ciSlots` to `{"ci-macos": 3}`. Keep the desktop session active.

2. Set each host's `agentUrl` to `https://<tailscale-fqdn>:8326` in `hosts.json`, using the machine's full Tailscale DNS name, such as `mac-1.example.ts.net`. Add `--listen 127.0.0.1:8326` to the agent command and restart it. On macOS, add both arguments as separate strings in the agent plist, then reload it with `launchctl bootout gui/$(id -u)/fleetinator-agent` and the bootstrap command above.
3. Install a GitHub App with the organization permission "Self-hosted runners: Read and write". Configure one scale set per pool. The `os` field accepts `linux` (default) or `darwin`. A macOS placement requires free simulator capacity and space on `/Volumes/CI`.

   ```json
   {"organization": "my-org", "clientId": "Iv1.abc", "installationId": 123, "scaleSets": [
     {"name": "linux", "runnerGroup": "my-group", "labels": ["linux-ci"], "cpuCores": 4, "memGb": 5},
     {"name": "mobilyze-macos", "os": "darwin", "runnerGroup": "my-group", "labels": ["self-hosted", "mobilyze-macos"], "cpuCores": 4, "memGb": 8}
   ]}
   ```

4. Start the server with `--scalesets <file>` and the App's private key in `FLEETINATOR_GH_APP_PRIVATE_KEY`.

Select a pool with `runs-on` and its label. Use `CI_SLOT_NAME` for stable cache and simulator identities. macOS preserves each slot's `_work` between jobs. Linux keeps the slot's home directory and gives each job an empty `/tmp`. Pass `--cgroup-parent=ci-runners.slice` to containers and mount files from `$RUNNER_TEMP`, since Docker sees the host's `/tmp`.

### Upgrades and recovery

For a macOS binary upgrade, stage the executable on the same filesystem with `install -m 755 ./fleetinator ~/.local/bin/fleetinator.new`, then `mv ~/.local/bin/fleetinator.new ~/.local/bin/fleetinator`. Restart only the agent with `launchctl kickstart -k gui/$(id -u)/fleetinator-agent`. Each slot runs independently and holds its lock through cleanup. A restarted agent tracks existing jobs and discards starts that no slot has picked up. After reboot, log back in to restore the LaunchAgents.

Runner self-update is off. `fleetinator runner-update --server http://127.0.0.1:8325 --token-file ~/.config/fleetinator/operator.token` checks stable GitHub releases and proposes both platform pins in one PR. Each pass installs the pins from `main` on at most one CI host, including after a revert. It drains the host only when another supervised host in the pool is healthy. A busy host stays drained until a later pass. A failed install stays drained for repair. The updater verifies every slot and fresh supervision before releasing its hold. Reserve the drain reason `runner-update` for this command. To take over a hold, drain the host with a different reason.

On x11, configure noninteractive Git and `gh` access to `ericlitman/fleetinator`, SSH to the registered CI hosts and passwordless setup privileges. Copy `ops/linux/fleetinator-runner-update.{service,timer}` into `~/.config/systemd/user/`, run `systemctl --user daemon-reload` and enable `systemctl --user enable --now fleetinator-runner-update.timer`. The timer runs every 15 minutes through `secrets-run agent-tooling studio2`. It reports failures to Hark and emits `fleetinator_runner_update_run` to PostHog. Aim to roll out releases within seven days. Hark raises a high-urgency page 20 days after the first stable release newer than an installed version.

macOS setup skips locked slots. For a stuck slot, drain first and check `/Volumes/CI/slots/<k>/runner.log`, the desktop session and the CI mount. Restore the session or mount and restart the agent. Leave slot locks and boot records intact.

After accounting for assigned and queued CI jobs, the server reserves one available slot for each idle scale set with an open session. Sets take turns when slots are scarce. A cloud-overflow or retained-host reservation can displace an idle offer once the lower advertised capacity takes effect. Ordinary reservations take priority over extra offers and offers for sets that already have work.

With `--webhook-listen`, the server also accepts signed `workflow_job` webhooks at `/fleetinator/github/webhook`, which give matching sets first turn and share any remaining slots among them. Set the secret in `FLEETINATOR_GH_WEBHOOK_SECRET`.

## Run Unfret Linux sandboxes

On a drained x86_64 CI host with Docker, jq, zstd, e2fsprogs and util-linux, run `sudo ops/linux/setup-unfret.sh "$USER"`. The script installs gVisor 20261221.0, restarts Docker when its configuration changes, and lets the agent run `fleetinator-sandbox-volume.sh` as root through `sudo`. The agent needs Docker access. Load the runner image locally as `unfret-linux:<rev>` for template `unfret-linux@<rev>`. The agent never pulls runner images.

Keep the CI listener and `agentUrl` above. Add `runsc` to the host's `capabilities` and set `ciSlots.unfret-linux` to `capacityUnits` (4 on bee101, 3 on each bee10-32gb host). Restart the agent and server. Check `runscReady` in `/v1/status` before undraining. The agent checks volume access and runs a canary container once at startup, so after you correct a `runscError`, restart it.

A sandbox can write `resources.disk` GiB under `/home/node/unfret`, `/tmp` and `/var/tmp`. `/run/unfret`, `/etc/hosts`, `/etc/hostname` and `/etc/resolv.conf` are read-only. Writes elsewhere go to an overlay in memory and count against its memory limit. Placement requires free space for the whole volume above the disk floor. When a container exits, the agent deletes its volume and frees its slot.

Use the operator bearer token for `/v1/instances` and the same token as `X-Agent37-Key` for `/v1/instances/{id}/preview/`. Sandboxes start with egress denied. An allowlist enables HTTPS CONNECT through the runner's loopback proxy. Each tunnel must open with a TLS ClientHello whose server name matches the CONNECT host. Every policy change closes existing connections, and the policy survives an agent restart. `exec` returns at most the first 1 MiB each of stdout and stderr. A create response with `status: "overflow"` directs the caller to Agent37.

## Back up and restore

`fleetinator backup` works while the server runs. It verifies every backup before publishing it. The destination directory must exist, and the destination file must not.

`server` stores its SQLite WAL database at `~/.local/state/fleetinator/fleetinator.db` and creates a missing state directory with mode `0700`. `server` and `backup` require the state directory and the directory of `--out` to be owned by the user that runs `fleetinator`, with mode `0700`.

To restore a backup, run these steps in one shell:

1. Stop the server.

   ```sh
   systemctl --user stop fleetinator-server
   ```

2. Set `BACKUP` to the backup file.

   ```sh
   BACKUP=/path/to/backup.db
   DB=~/.local/state/fleetinator/fleetinator.db
   ```

3. Stage the backup next to the database and verify the staged copy with `sqlite3`. Then move the old database and its sidecar files into a recovery directory, and move the staged backup into place. SQLite would otherwise apply the old sidecar files to the restored database.

   ```sh
   STAGE_DIR="$(mktemp -d "$(dirname "$DB")/.restore-XXXXXX")" &&
     install -m 600 -- "$BACKUP" "$STAGE_DIR/fleetinator.db" &&
     [ -s "$STAGE_DIR/fleetinator.db" ] &&
     INTEGRITY="$(sqlite3 "$STAGE_DIR/fleetinator.db" 'PRAGMA integrity_check;')" &&
     [ "$INTEGRITY" = ok ] &&
     FOREIGN_KEYS="$(sqlite3 "$STAGE_DIR/fleetinator.db" 'PRAGMA foreign_key_check;')" &&
     [ -z "$FOREIGN_KEYS" ] &&
     PRE_DIR="$(mktemp -d "$(dirname "$DB")/.pre-restore-XXXXXX")" &&
     (
       for file in "$DB" "$DB-wal" "$DB-shm" "$DB-journal"; do
         [ ! -e "$file" ] || mv -- "$file" "$PRE_DIR/" || exit 1
       done
     ) &&
     mv -- "$STAGE_DIR/fleetinator.db" "$DB" &&
     rmdir -- "$STAGE_DIR" &&
     echo "restored $DB"
   ```

   If this step does not print `restored`, do not continue. After a failed copy or verification, the database and its sidecar files are unchanged. After a failed move, `$PRE_DIR` holds the files that were moved.

4. Start the server and check its health.

   ```sh
   systemctl --user start fleetinator-server
   curl -sf --retry 5 --retry-connrefused http://127.0.0.1:8325/health
   ```

   `/health` does not check the restored data. Keep `$PRE_DIR` until you have verified the contents of the restored database and no longer need the old one.
