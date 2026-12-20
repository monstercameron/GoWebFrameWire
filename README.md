# GoWebFrameWire

[![Reference build](https://github.com/monstercameron/GoWebFrameWire/actions/workflows/pages.yml/badge.svg)](https://github.com/monstercameron/GoWebFrameWire/actions/workflows/pages.yml)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**[Browse the API proposal](https://monstercameron.github.io/GoWebFrameWire/)** · [Read the signatures](docs/api.md) · [Discuss the design](https://github.com/monstercameron/GoWebFrameWire/issues) · [Contribute](CONTRIBUTING.md)

GoWebFrameWire is the server integration layer proposed for [GoWebFrameWerks](https://github.com/monstercameron/GoWebFrameWerks) on **Go 1.28**. The [v1.0 acceptance plan](docs/v1.md) starts with one feed, two instances and a shared Go contract. Browser calls use WebSockets over HTTP/2. A native gRPC client calls the same service.

**Early implementation** · The root module provides [`wire.Chain`](chain.go) for composing standard HTTP middleware. Run `go test ./...` with Go 1.28rc1 and see the [runnable example](chain_test.go). The server and transport integrations remain proposals. The [reference site](site/) is built with GoWebFrameWerks and [GoWebFrameWidgets](https://github.com/monstercameron/GoWebFrameWidgets). The signatures below are proposals.

Follow the [v1 delivery plan](https://github.com/monstercameron/GoWebFrameWire/issues/6) for dependencies and acceptance criteria. The first phase covers [module layout](docs/module-layout.md), [API ownership](docs/compatibility.md), [trust boundaries](docs/trust-boundaries.md) and [resource budgets](docs/budgets.md).

## Proposed Werks integration

```go
a := app.New(mux, app.WithRPC(rpc.NewBinding(shared.RPC)))
rpc.Handle(a, shared.LoadFeed, loadFeed)
w, err := wire.New(
	wire.WithRegistry(a),
	wire.WithLogger(logger),
	wire.WithAuthenticator(appAudience, authenticator),
	wire.WithAdmission(shared.LoadFeed, mayReadFeed),
	wire.WithLimits(shared.LoadFeed,
		wire.WithRate(wire.PerSubject, rateLimiter),
		wire.WithConcurrency(concurrencyLimiter),
		wire.WithTimeout(2*time.Second)),
)
if err != nil {
	return err
}

return app.ListenAndServeContext(ctx, addr, w.Wrap(a.Handler()))
```

This sketch uses a configured router `mux`, a fixed application audience `appAudience`, a one-query registry, an app authenticator, a method check and Werks limiters. Register all handlers first. The proposed `rpc.NewBinding` isolates handlers per server. `WithRegistry` installs admission and freezes only that server’s snapshot. Middleware admits the procedure. The typed service still [checks each resource](ideas.md#one-policy-across-transports), including during SSR. Production also needs [coordinated draining](docs/api.md#server-lifecycle).

Wire targets Go 1.28, currently in preview. **Use the Go standard library directly wherever possible.** Reuse Werks' existing contracts, add small helpers for gaps and keep provider-specific code behind narrow interfaces. The goal is to minimize the API Wire has to support.

**[Dependency rule](ideas.md#when-to-add-a-dependency)** — Implement straightforward gaps ourselves. Bring in a maintained dependency when a correct, well-tested implementation would be too complex to build or maintain in Wire.

## Design notes

- [Web app profiles](docs/v1.md#web-app-profiles) cover public sites, JSON APIs, SaaS, uploads, payments, webhooks and live sessions.
- [Contributor guide](AGENTS.md) describes Wire's engineering rules and verification steps.
- [The same feed with and without Wire](ideas.md#the-same-feed-with-and-without-wire) shows the proposed Go API.
- [Programmable middleware](ideas.md#programmable-middleware-flows) shows how to compose handlers at app, group and route scope.
- [Production MCP and server rendering](docs/mcp-ssr.md) cover a page load, an agent read and a user-approved post.
- [HTML fragments](docs/html-fragments.md) cover plain forms, htmx and HTMLeX.
- [Shared state and replay](docs/v1.md#shared-state-and-replay) define cross-instance quotas, durable work and invalidation.
- [Agent workflows](docs/agent-workflows.md) pair a reviewable assistant draft with a regression test for late responses.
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
| Werks | Owns the bridge, retries, rate limits, probes, database helpers and `fw`. Shared method descriptors and dependency-aware readiness are proposed extensions. |
| Wire | Runs in the application process. Connects verified identity and typed resource authorization to Werks handlers, render policies, optional MCP tools and providers. |
| Wire gateway | A separate package under `wire/gateway` routes hosts and forwards traffic. An opaque socket cannot carry gateway-enforced procedure policies. |
| Widgets | Renders the feed and the protected operations dashboard. |

## What proves v1.0

The proposed `fw new --template=feed` generates a working stack. Run it on two instances with PostgreSQL migrations, sign-in, per-call permissions, a durable background job and live updates on both instances. Verify the browser negotiated HTTP/2 Extended CONNECT and a native gRPC client reaches the same service. Stream the authorized feed into the browser. Review and undo an assistant draft locally. Let a scoped agent read the feed and post the approved content. Verify a denied operation stays denied and a retried post commits once. Trace the calls and roll both servers while an already-loaded Wasm client keeps working.

Start with the [Werks prerequisites and owners](docs/v1.md#a-fix-werks-first). The [release rehearsal](docs/v1.md#release-rehearsal) defines the finish line. HTTP/3, gRPC-Web and WebRTC follow v1.

## Documentation and support

Run `go run -C site -tags production .` from the repo root to render [docs/api.md](docs/api.md) as static HTML. Open `site/dist/index.html`. Only the reference site needs a Go module at this stage. See [contributing](CONTRIBUTING.md), [support](SUPPORT.md), [security](SECURITY.md), [changelog](CHANGELOG.md) and the [MIT license](LICENSE).
