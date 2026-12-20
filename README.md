# GoWebFrameWire

[![Reference build](https://github.com/monstercameron/GoWebFrameWire/actions/workflows/pages.yml/badge.svg)](https://github.com/monstercameron/GoWebFrameWire/actions/workflows/pages.yml)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**[Browse the API proposal](https://monstercameron.github.io/GoWebFrameWire/)** · [Read the signatures](docs/api.md) · [Discuss the design](https://github.com/monstercameron/GoWebFrameWire/issues) · [Contribute](CONTRIBUTING.md)

GoWebFrameWire is a proposed Go server for [GoWebFrameWerks](https://github.com/monstercameron/GoWebFrameWerks) applications. Its first goal is to let a browser and a native Go client call the same service using the same Go types. The browser multiplexes calls through a WebSocket. The native client uses HTTP/2 gRPC.

**Design review** · No server binary, installable library or published API yet. The [reference site](site/) is built with GoWebFrameWerks and [GoWebFrameWidgets](https://github.com/monstercameron/GoWebFrameWidgets). The signatures below are proposals.

## Adding Wire to a Werks app

```go
w, err := wire.New(
	wire.WithLogger(logger),
	wire.WithPolicy(shared.LoadFeed, feedPolicy),
)
if err != nil {
	return err
}

rpc.WithMiddleware(a, w.RPCMiddleware())
rpc.Handle(a, shared.LoadFeed, loadFeed)
return app.ListenAndServeContext(ctx, addr, w.Handler(a.Handler()))
```

The app keeps its existing procedure and typed handler. Wire applies the policy to that procedure, including calls made during server rendering.

Wire targets Go 1.28, currently in preview. **Use the Go standard library directly wherever possible.** Reuse Werks' existing contracts, add small helpers for gaps and keep provider-specific code behind narrow interfaces. The goal is to minimize the API Wire has to support.

**[Dependency rule](ideas.md#when-to-add-a-dependency)** — Implement straightforward gaps ourselves. Bring in a maintained dependency when a correct, well-tested implementation would be too complex to build or maintain in Wire.

## Design notes

- [Contributor guide](AGENTS.md) describes Wire's engineering rules and verification steps.
- [The same feed with and without Wire](ideas.md#the-same-feed-with-and-without-wire) shows the proposed Go API.
- [Programmable middleware](ideas.md#programmable-middleware-flows) shows how to compose handlers at app, group and route scope.
- [Transport plan](PROTOCOLS.md) covers the WebSocket tunnel, HTTP/2, HTTP/3 and WebRTC.
- [Werks compatibility](ideas.md#make-werks-compatibility-the-standard) maps existing framework APIs to interchangeable providers.
- [Request policies](ideas.md#policies-retries-and-error-handling) cover admission, retries, circuit breakers and HTTP and gRPC errors.
- [Storage and caching](ideas.md#give-applications-two-storage-apis) define record durability, revisions and cache expiry.
- [SQL provider design](ideas.md#swappable-sql-providers) shows how MySQL, PostgreSQL and SQLite can share one application contract.
- [Operations plan](ideas.md#structured-logs-retention-health-and-status) covers structured logs, retention, health probes and protected status.
- [Deployment defaults](ideas.md#lightweight-deployment-defaults) cover configuration, proxy trust, browser origins, rolling updates and shutdown.
- [Test checklist](ideas.md#first-experiments) groups the proposed experiments by area.

## Where Wire fits

| Project | Responsibility |
| --- | --- |
| GoWebFrameWerks | Renders pages, serves Wasm assets, handles RPC and runs application logic. |
| GoWebFrameWidgets | Provides styled controls, layouts, charts and themes. |
| GoWebFrameWire | Routes HTTP, WebSockets and gRPC, bridges browser tunnels to HTTP/2 services, and limits traffic per app. |

Werks already provides an HTTP server, health endpoints, graceful shutdown and a gRPC tunnel implementation. Its [deployment guide](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/docs/17-deployment-guide.md) recommends limiting concurrent renders at the reverse proxy. Wire can use the same library packages as a Werks application.

## First milestone — one Go contract, two transports

Use one shared Go package to run a live feed through a Wasm WebSocket client and a native HTTP/2 gRPC client. Prove that cancelling one subscription leaves another active on the same socket. Then test concurrent bidirectional calls against an independent gRPC service.

## Hosting milestone — two apps, one listener

Run the Werks counter and full-stack RPC examples as separate processes. Start Wire on the same machine. Both apps should work through one port, including streamed responses. If one app stops, the other should keep serving requests.

Proposed configuration for the local demo

```json
{
  "listen": "127.0.0.1:8080",
  "apps": [
    { "host": "counter.localhost", "upstream": "http://127.0.0.1:9001", "maxInFlight": 16 },
    { "host": "posts.localhost", "upstream": "http://127.0.0.1:9002", "maxInFlight": 16 }
  ]
}
```

The limits are examples for ordinary HTTP requests. Give long-lived sockets, active RPC streams and buffered bytes separate budgets so that subscriptions cannot exhaust the capacity reserved for page loads.

### Build order

1. **Validate configuration.** Use the standard library and the Werks transport package. Propose `wire check` and `wire serve`. Reject duplicate hosts, invalid limits and non-loopback targets for the local demo.
2. **Route requests.** Use `net/http/httputil.ReverseProxy` with a fixed host map. Preserve the original host, path, query, cookies, security headers and streaming behavior. Rebuild forwarding headers from trusted connection details. Return 404 for unknown hosts.
3. **Isolate failures.** Refuse excess requests with 503 and release capacity on cancellation. Support an optional readiness path per app. When absent, rely on connection failures and return 502 if the upstream cannot be reached.
4. **Make failures visible.** Log app name, status, duration and failure reason. Omit credentials, cookies, query strings and request bodies. Drain active requests on shutdown with a deadline.

### Acceptance tests

- Open each hostname and verify that it serves the correct page and Wasm assets. Check that the counter responds to clicks.
- Submit a post and verify that a second client receives the live update before the stream closes.
- Saturate one app, confirm a 503 there and verify the other app still responds. Disconnect a client and check that capacity returns.
- Stop and restart one upstream. Verify that Wire recovers without a restart and never sends the failed request to the other app.

## Documentation and support

Run `go run -C site -tags production .` from the repo root to render [docs/api.md](docs/api.md) as static HTML. Open `site/dist/index.html`. Only the reference site needs a Go module at this stage. See [contributing](CONTRIBUTING.md), [support](SUPPORT.md), [security](SECURITY.md), [changelog](CHANGELOG.md) and the [MIT license](LICENSE).

## Decisions before a public release

- Should Wire terminate HTTPS itself or run behind an existing TLS proxy? Keep the first demo on loopback until this is settled.
- Should Wire eventually start and restart app binaries? For the first milestone, the developer starts both apps separately.
- Would a Widgets dashboard help operators inspect traffic and readiness? Start with logs and add a dashboard once the operational questions are clear.
