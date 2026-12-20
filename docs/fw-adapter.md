# Wire adapter for fw

The [adapter](../providers/sql/cmd/fw-wire/main.go) runs once per request. Werks v1.15.0 calls this versioned boundary for `fw check --wire`, `fw serve`, `fw status` and `fw migrate plan|apply` ([Werks PR #123](https://github.com/monstercameron/GoWebFrameWerks/pull/123)). Build it with Go 1.28rc1 from a reviewed Wire checkout. From the repository root, with `GOWORK=off`, run

```sh
go -C providers/sql install ./cmd/fw-wire
```

Set `FW_WIRE_ADAPTER` to the absolute path of the installed executable for Werks v1.15.0 or a compatible CLI. Use a trusted location outside the application checkout. No project file should select the executable or the status destination. Werks #95 tracks the separate feed generator and exact-version consumer checks; its validation and adapter-boundary prerequisite is delivered in v1.15.0.

## Version 1

The process receives exactly two arguments, `v1` and one operation. It reads one JSON document up to 1 MiB on stdin and emits one newline-terminated JSON object on stdout. Never put credentials in arguments, configuration values, migration names or SQL.

| Operation | Document | Environment | Success data |
| --- | --- | --- | --- |
| `check` | `{"drainDelay":"3s","secrets":{"db":"env:APP_DB"}}` | None | Effective delay, its source, unresolved secret count and unresolved runtime policy flag |
| `status` | `{"url":"https://admin.example.org/status","applicationID":"feed-a"}` | `WIRE_STATUS_TOKEN` | Verified [operator snapshot](../operator/) for this application |
| `migrate-plan` | [Reviewed migration document](../providers/sql/README.md#explicit-migrations) | None | Complete ordered list of versions, public names and checksums |
| `migrate-apply` | Same reviewed document | `WIRE_MIGRATION_DSN` | `{"applied":true}` after the database ledger matches, including a replay |

An example check result is

```json
{"version":1,"ok":true,"data":{"drainDelay":"3s","source":"json","unresolvedSecrets":1,"runtimePolicySettingsUnresolved":true}}
```

Success exits 0. An invalid document, operation or required credential configuration exits 2 with `{"version":1,"ok":false,"error":"invalid_request"}`. A runtime failure exits 1 with `{"version":1,"ok":false,"error":"unavailable"}`. Treat failed writes, inconsistent exits and malformed responses as failures.

Inspection uses [config.Inspect](../config/report.go) without overrides. It never resolves credentials, opens a listener, starts the app or connects to a database. The schema accepts only application drain delay and secret references. It rejects gateway and developer tool configuration. The application still owns runtime registrations, authorization, resource limits, startup validation and shutdown.

Status requires a trusted HTTPS endpoint without credentials, query or fragment. Redirects are disabled and the request timeout is ten seconds. A successful fetch can still report an unready application.

Planning uses an empty ledger and cannot identify outstanding changes on a running server. Apply validates the history before reading the DSN and uses a dedicated pool with a two-minute deadline. On an interrupted apply, inspect the ledger and follow the [engine recovery instructions](../providers/sql/README.md#explicit-migrations) before retrying. Serving never triggers migrations.
