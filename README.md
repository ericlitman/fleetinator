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
- `fleetinator pick --workload <kind> [--cpu <cores>] [--mem <gb>] [--slot-kind <kind>] [--sim-user <user>] [--retained-host <host>] [--os any|linux|darwin] [--json]`
- `fleetinator decisions [--host <host>] [--limit <n>] [--json]`
- `fleetinator drain <host> [--reason <text>]`
- `fleetinator undrain <host>`
- `fleetinator worker force-release <worker-id> [--reason <text>]`
- `fleetinator backup --out <backup.db>`
- `fleetinator hosts validate --file <hosts.json>`
- `fleetinator hosts export --file <hosts.json> --format workflow-hosts|data-retention`

`pick`, `decisions`, `drain`, `undrain` and `worker force-release` take `--server <url>` and `--token-file <operator.token>`, like `status`.

The agent reports every 5 seconds. The server reads `hosts.json` and `tokens.json` at startup.

## Placement API

All requests take the operator token, except `confirm-exit`, which takes the token of the worker's host.

| Request | Effect |
| --- | --- |
| `POST /v1/reservations` | Places, queues, overflows or rejects a request |
| `GET /v1/reservations/{id}` | Returns the current reservation |
| `POST /v1/assignments/{id}/heartbeat` | Keeps a `heartbeat` assignment active |
| `POST /v1/assignments/{id}/release` | Releases an assignment, or starts draining its worker |
| `POST /v1/workers/{id}/confirm-exit` | Frees a worker slot after exit and cleanup. HTTP `404` means that the server holds no such worker, so the host frees its own slot |
| `POST /v1/workers/{id}/force-release` | Frees a worker slot without host confirmation |
| `POST /v1/pick` | Previews where a new request would go after every queued one, and records nothing |
| `POST /v1/hosts/{host}/drain`, `/undrain` | Stops or allows new placements on a host |
| `GET /v1/decisions?host=&workloadKind=&limit=` | Returns the placement audit log |

A reservation request looks like this:

```json
{"idempotencyKey": "run-42", "workloadKind": "run-these", "basePriority": 4, "cpuCores": 4, "memGb": 8, "worktreePath": "/home/me/worktrees/run-42", "os": "any"}
```

- `os` defaults to `any`. The scheduler tries always-on Linux hosts first, then always-on Macs. With `overflow: "cloud"`, it overflows instead of using a Mac. Set `os` to `linux` or `darwin` to require that OS.
- Laptops come last and require `allowLaptop: true`. A `retainedHost` pins the request to that host regardless of tier.
- `basePriority` is `1` (highest) to `5`. A queued request gains `--aging-rate` levels per second, one level per minute by default.
- `idempotencyKey` returns the stored reservation on every replay, including `failed` and `overflowed` ones. Reusing a key with a different request returns HTTP `409`. Use a new key to try a failed request again.
- `lifecycle` decides what silence does. A request with `slotKind` is `worker-backed`; it becomes `unknown` when its host stops reporting, and only `confirm-exit`, a host reboot or `force-release` frees its slot. Until then, `release` returns HTTP `409`. A request without `slotKind` is `heartbeat` (the default), which becomes `unknown` after 60 seconds without a heartbeat, or `t3-run-verified`, which never expires.
- A host with `unknown` work keeps that capacity reserved and takes no new placements.

## Authentication and limits

- `server` requires `--tokens`. `tokens.json` maps each host name to its telemetry bearer token (`POST /v1/telemetry/{host}`) and `"operator"` to the operator bearer token (every other `/v1` request, except as listed above). `operator` is not a valid host name.
- `agent` and the operator commands require `--token-file`, a file that holds one token.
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

## Run GitHub Actions jobs on Linux hosts

The server can run an organization's GitHub Actions jobs on Linux hosts through runner scale sets. Each job gets a new runner in a free slot.

A job can act as root on its host, because runner accounts belong to the `docker` group. Use a runner group that only trusted repositories can use.

1. On each x86_64 host with Docker installed, create the slots:

   ```sh
   sudo ops/linux/setup.sh "$USER" 2
   ```

   Runner self-update is off. GitHub stops sending jobs to a runner 30 days after a newer release, so update the runner within that time:

   1. Update `version` and `digest` in `setup.sh`.
   2. Run `fleetinator drain <host>`.
   3. Wait until no CI job runs on the host.
   4. Run `setup.sh` again.
   5. Run `fleetinator undrain <host>`.

2. Add `--listen 127.0.0.1:8326` to the agent's command, put TLS in front of it and restart the agent:

   ```sh
   tailscale serve --bg --https=8326 http://127.0.0.1:8326
   ```

3. In `hosts.json`, set `agentUrl` to `https://<host>:8326`, `containers` to `true` and `ciSlots` to `{"ci-linux": 2}` for that host.

4. Create a GitHub App with the organization permission "Self-hosted runners: Read and write", and install it. Describe the scale sets in a file:

   ```json
   {"organization": "my-org", "clientId": "Iv1.abc", "installationId": 123, "scaleSets": [
     {"name": "linux", "runnerGroup": "my-group", "labels": ["linux-ci"], "cpuCores": 4, "memGb": 5}
   ]}
   ```

5. Start the server with `--scalesets <file>` and the App's private key in `FLEETINATOR_GH_APP_PRIVATE_KEY`.

Workflows select the runners with `runs-on` and one of the labels. Containers must pass `--cgroup-parent=ci-runners.slice` to stay inside the CI limits. `CI_SLOT_NAME` names the slot, which keeps its home directory between jobs. Each job has its own empty `/tmp`. Docker containers mount paths from the host's `/tmp` instead, so mount files from `$RUNNER_TEMP`.

After accounting for assigned and queued CI jobs, the server reserves one available slot for each idle scale set with an open session. Sets take turns when slots are scarce. A cloud-overflow or retained-host reservation can displace an idle offer once the lower advertised capacity takes effect. Ordinary reservations take priority over extra offers and offers for sets that already have work.

With `--webhook-listen`, the server also accepts signed `workflow_job` webhooks at `/fleetinator/github/webhook`, which give matching sets first turn and share any remaining slots among them. Set the secret in `FLEETINATOR_GH_WEBHOOK_SECRET`.

## Run Unfret Linux sandboxes

On a drained x86_64 CI host with Docker, jq, zstd, e2fsprogs and util-linux, run `sudo ops/linux/setup-unfret.sh "$USER"`. The script installs gVisor 20261221.0 and restarts Docker when its configuration changes. The agent needs Docker access and passwordless `sudo -n` for mount, umount and install. Load the runner image locally as `unfret-linux:<rev>` for template `unfret-linux@<rev>`. The agent never pulls runner images.

Keep the CI listener and `agentUrl` above. Add `runsc` to the host's `capabilities` and set `ciSlots.unfret-linux` to `capacityUnits` (4 on bee101, 3 on each bee10-32gb host). Restart the agent and server. Check `runscReady` in `/v1/status` before undraining. The startup canary uses the local Alpine image.

Use the operator bearer token for `/v1/instances` and the same token as `X-Agent37-Key` for `/v1/instances/{id}/preview/`. Sandboxes start with egress denied. An allowlist enables HTTPS CONNECT through the runner's loopback proxy. Restoring `deny-all` closes existing tunnels. A create response with `status: "overflow"` directs the caller to Agent37.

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
