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
- `fleetinator status --server <url> [--json]`
- `fleetinator backup --db <fleetinator.db> --out <backup.db> [--verify]`
- `fleetinator hosts validate --file <hosts.json>`
- `fleetinator hosts export --file <hosts.json> --format workflow-hosts|data-retention`
- `fleetinator service <server|agent> <install|uninstall|restart|status|logs>`
