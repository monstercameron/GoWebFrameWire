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

Inspection uses [config.Inspect](../config/report.go) without overrides. It never resolves credentials, opens a listener, starts the app or connects to a database. The application schema accepts drain delay and secret references. An optional `gateway` object is validated by `fw-wire` and summarized as host and management-listener counts; arbitrary gateway fields are rejected. It does not accept developer tool configuration.

## Gateway mode

Install this `fw-wire` build, then ask Werks to run it as the app executable:

```sh
fw serve --wire /etc/feed/gateway.json --app /usr/local/bin/fw-wire
```

Werks passes the validated document on stdin and starts the executable without arguments. In this mode, `fw-wire` starts a dedicated public listener and, optionally, a separate management listener. The public listener selects only configured hosts and forwards to each fixed HTTP(S) origin. A target cannot include credentials, a path, query or fragment. Each host requires a readiness URL on the same origin and a positive `maxInFlight`. Request forwarding remains opaque to procedure authorization; enforce procedure and resource policy in the destination application.

Example:

```json
{
  "gateway": {
    "listen": "127.0.0.1:8080",
    "managementListen": "127.0.0.1:8081",
    "drainTimeout": "30s",
    "trustedProxies": ["127.0.0.1/32"],
    "hosts": {
      "feed.example.org": {
        "target": "http://127.0.0.1:9090",
        "readyURL": "http://127.0.0.1:9090/readyz",
        "maxInFlight": 100
      },
      "admin.example.org": {
        "target": "http://127.0.0.1:9091",
        "readyURL": "http://127.0.0.1:9091/readyz",
        "maxInFlight": 20
      }
    }
  }
}
```

The management listener exposes only `/livez` and `/readyz`; bind it to a private interface or protect it at the network boundary. `/readyz` is successful only while all configured hosts are ready. A single unhealthy host returns 503 for that host while healthy hosts continue serving. Shutdown stops public and management admission and drains gateway work up to `drainTimeout` (30 seconds by default). HTTP/1.1 CONNECT and upgrade forwarding are supported by the gateway; HTTP/2 Extended CONNECT remains unavailable until the Werks server support is delivered.

Status requires a trusted HTTPS endpoint without credentials, query or fragment. Redirects are disabled and the request timeout is ten seconds. A successful fetch can still report an unready application.

Planning uses an empty ledger and cannot identify outstanding changes on a running server. Apply validates the history before reading the DSN and uses a dedicated pool with a two-minute deadline. On an interrupted apply, inspect the ledger and follow the [engine recovery instructions](../providers/sql/README.md#explicit-migrations) before retrying. Serving never triggers migrations.
