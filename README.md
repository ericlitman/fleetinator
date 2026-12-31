# fleetinator

Unified fleet host-allocator, 5-second telemetry plane, and worker supervisor for mixed macOS and Linux fleets.

## Build

`fleetinator` builds with `CGO_ENABLED=0` using pure-Go SQLite (`modernc.org/sqlite`):

```sh
CGO_ENABLED=0 go build .
```

## Subcommands

- `fleetinator server --hosts <hosts.json> --tokens <tokens.json> --db <fleetinator.db> --listen 127.0.0.1:8325`
- `fleetinator agent --host <name> --server <url> --token-file <host.token>`
- `fleetinator status --server <url> --token-file <operator.token> [--json]`
- `fleetinator backup --db <fleetinator.db> --out <backup.db>`
- `fleetinator hosts validate --file <hosts.json>`
- `fleetinator hosts export --file <hosts.json> --format workflow-hosts|data-retention`

The agent reports every 5 seconds. The server reads `hosts.json` and `tokens.json` at startup; restart it to apply changes.

## Authentication and limits

- `server` requires `--tokens`. `tokens.json` maps each host name to its telemetry bearer token (`POST /v1/telemetry/{host}`) and `"operator"` to the fleet status bearer token (`GET /v1/status`). `operator` is not a valid host name.
- `agent` and `status` require `--token-file`, a file that holds one token.
- `tokens.json` and token files must be owned by the user that runs `fleetinator`, with mode `0600`. The directory of `tokens.json` must have the same owner and mode `0700`.
- `agent` and `status` send tokens only to an `https://` URL or to `http://` with a loopback IP address, such as `http://127.0.0.1:8325`. They reject `http://localhost`, URLs with embedded credentials, and HTTP redirects.
- `POST /v1/telemetry/{host}` rejects request bodies larger than 4 MiB with HTTP `413`.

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

## Back up and restore

`fleetinator backup` works while the server runs. It verifies every backup before publishing it. The destination directory must exist, and the destination file must not.

`server` and `backup` require the directory of `--db` and the directory of `--out` to be owned by the user that runs `fleetinator`, with mode `0700`. `server` creates a missing `--db` directory with mode `0700`. Every directory above them must be owned by root or that user, and must not be group- or world-writable unless it has the sticky bit, as `/tmp` does.

To restore a backup, run these steps in one shell:

1. Stop the server.

   ```sh
   systemctl --user stop fleetinator-server
   ```

2. Set `BACKUP` to the backup file, `DB` to the `db=` path that the server logged when it started, and `LISTEN` to the `--listen` address of the server (default `127.0.0.1:8325`). The `db=` path is the `--db` file. Without `--db`, it is `$XDG_STATE_HOME/fleetinator/fleetinator.db` when the `XDG_STATE_HOME` value of the server is an absolute path, otherwise `~/.local/state/fleetinator/fleetinator.db`.

   ```sh
   BACKUP=/path/to/backup.db
   DB=/path/to/fleetinator.db
   LISTEN=127.0.0.1:8325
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
   curl -sf --retry 5 --retry-connrefused "http://$LISTEN/health"
   ```

   `/health` does not check the restored data. Keep `$PRE_DIR` until you have verified the contents of the restored database and no longer need the old one.
