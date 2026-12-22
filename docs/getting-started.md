# Getting started with Wire

Wire v0.4.0 requires Go 1.28rc1 or a newer compatible Go 1.28 toolchain. Set
`GOTOOLCHAIN=auto` so Go can select the toolchain declared by the module. This
example uses GoWebFrameWerks v1.18.0.

## Create a server

```sh
mkdir wire-app
cd wire-app
go mod init example.com/wire-app
go get github.com/monstercameron/GoWebFrameWire/wire@v0.4.0
go get github.com/monstercameron/GoWebFrameWerks/rpc@v1.18.0
```

Copy [`main.go`](../examples/quickstart/main.go) into this directory. Then run
`go mod tidy` to resolve and record the module checksums.

Import the adapters as `wire "github.com/monstercameron/GoWebFrameWire/wire"`,
`github.com/monstercameron/GoWebFrameWire/identity`, and
`github.com/monstercameron/GoWebFrameWerks/rpc`. Declare a typed query with
`rpc.Query[Input, Output]` and register it using the typed procedure name;
attach its handler with `wire.WithProcedure`, and create the server with
`wire.New`. The runnable
[quickstart module](../examples/quickstart/) has the complete flow, including a
credential verifier, a signed session cookie, protected HTTP routing, typed
RPC dispatch, health probes, timeouts and graceful shutdown. Its demo sign-in
is deliberately a small example credential check; replace it with your
application's real identity provider before deployment.

Run it with secrets supplied by your deployment environment:

```sh
export APP_SESSION_SECRET="replace-with-at-least-32-random-characters"
export APP_DEMO_PASSWORD="replace-with-a-secret-password"
export APP_ADDR=":8080"
go run .
```

`GET /healthz` reports process liveness, `GET /readyz` reports admission
readiness, `POST /signin` accepts URL-encoded `username=demo` and the configured
password, `GET /private` requires the resulting session, and
`POST /_fw/rpc/quickstart.greeting` invokes the typed query with JSON input.
The example sets the session cookie `Secure`; access it through HTTPS.

## Deploy behind a TLS proxy

Terminate TLS at a trusted ingress and forward HTTP to the app over a protected
network or loopback. Preserve the external HTTPS scheme and host for application
origin checks, and configure Wire's `boundary.WithBoundary` trusted proxy and
host policy when accepting forwarded identity. Do not trust forwarded headers
from arbitrary clients. Keep session secrets in a secret manager, rotate them
with a planned session invalidation, and use a durable shared session/revocation
store when running multiple instances.

## Production checklist

- Set explicit read, header, write and idle timeouts, request/body limits and
  concurrency limits appropriate to the workload.
- Replace the demo password check with a real verifier and use a scoped
  principal, durable revocation and shared session storage for multi-instance
  deployments. Keep signing keys and credentials out of source control.
- Configure liveness and readiness endpoints; readiness must check required
  dependencies with bounded contexts and go unready before shutdown.
- Handle SIGINT/SIGTERM, stop admission, drain Wire with a deadline, then shut
  down the `http.Server` with a deadline.
- Restrict proxy trust, hostnames, CORS and cookie origins independently. Keep
  the session cookie Secure, HttpOnly and SameSite, and protect state-changing
  browser requests against CSRF.
- Use structured logs and avoid logging credentials, cookies, payloads or raw
  query strings. Add metrics and alerts for saturation, dependency failures and
  shutdown timeouts.

For deeper API guidance, see the [API reference](api.md), [protocols](../PROTOCOLS.md),
[trust boundaries](trust-boundaries.md), and [resource budgets](budgets.md).
