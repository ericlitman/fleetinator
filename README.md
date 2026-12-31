# fleetinator

Unified fleet host-allocator, 5-second telemetry plane, and worker supervisor for mixed macOS and Linux fleets.

## Build

`fleetinator` builds with `CGO_ENABLED=0` using pure-Go SQLite (`modernc.org/sqlite`):

```sh
CGO_ENABLED=0 go build .
```

## Subcommands

- `fleetinator server --hosts <hosts.json> --tokens <tokens.json> --db <fleetinator.db> --listen 127.0.0.1:8325`
- `fleetinator agent --host <name> --server <url> --token-file <token> --listen 127.0.0.1:8326`
- `fleetinator status --server <url> --token-file <operator.token> [--json]`
- `fleetinator backup --db <fleetinator.db> --out <backup.db> [--verify]`
- `fleetinator hosts validate --file <hosts.json>`
- `fleetinator hosts export --file <hosts.json> --format workflow-hosts|data-retention`
- `fleetinator service <server|agent> <install|uninstall|restart|status|logs> [-- <exec-args...>]`

Example agent service install:

```sh
fleetinator service agent install -- --host <name> --server https://<server-host>:8325 --token-file ~/.config/fleetinator/token
```

## Authentication and Limits

- When `--tokens` is configured, `tokens.json` maps each host short name to its telemetry bearer token (`POST /v1/telemetry/{host}`) and `"operator"` to the fleet status bearer token (`GET /v1/status`).
- When `--tokens` is omitted, `fleetinator server` only binds loopback listen addresses.
- Sending bearer tokens from `agent` or `status` requires an `https://` URL or a loopback `http://` URL; HTTP redirects are rejected.
- `POST /v1/telemetry/{host}` rejects request bodies larger than 4 MiB with HTTP `413`.
