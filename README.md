# GoWebFrameWire

[![Reference build](https://github.com/monstercameron/GoWebFrameWire/actions/workflows/pages.yml/badge.svg)](https://github.com/monstercameron/GoWebFrameWire/actions/workflows/pages.yml)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**[Browse the API proposal](https://monstercameron.github.io/GoWebFrameWire/)** · [Read the signatures](docs/api.md) · [Discuss the design](https://github.com/monstercameron/GoWebFrameWire/issues) · [Contribute](CONTRIBUTING.md)

GoWebFrameWire is the server integration layer proposed for [GoWebFrameWerks](https://github.com/monstercameron/GoWebFrameWerks) on **Go 1.28**. The [v1.0 acceptance plan](docs/v1.md) starts with one feed, two instances and a shared Go contract. Browser calls use WebSockets over HTTP/2. A native gRPC client calls the same service.

**Early implementation** · The [reference site](site/) uses Werks and [Widgets](https://github.com/monstercameron/GoWebFrameWidgets). The v1 API and transport examples are design targets.

Follow the [v1 delivery plan](https://github.com/monstercameron/GoWebFrameWire/issues/6) for dependencies and acceptance criteria. The first phase covers [module layout](docs/module-layout.md), [API ownership](docs/compatibility.md), [trust boundaries](docs/trust-boundaries.md) and [resource budgets](docs/budgets.md).

## Install

Use Go 1.28rc1 or a compatible newer toolchain. Inside a Go module, run

```sh
go get github.com/monstercameron/GoWebFrameWire/wire
```

Import `"github.com/monstercameron/GoWebFrameWire/wire"`; the package name is `wire`. The repository root holds only the module definition and documentation, and every package lives in its own directory. Pin the current release with `@v0.4.0`:

```sh
go get github.com/monstercameron/GoWebFrameWire/wire@v0.4.0
```

Follow the [getting started guide](docs/getting-started.md) for a complete deployable server example.

The optional modules are tagged separately. Add only the ones you use:

```sh
go get github.com/monstercameron/GoWebFrameWire/providers/sql@v0.4.0      # SQLite, PostgreSQL and MySQL providers
go get github.com/monstercameron/GoWebFrameWire/mcp@v0.4.0                # MCP resource adapter
go get github.com/monstercameron/GoWebFrameWire/socket@v0.4.0             # application WebSockets
go get github.com/monstercameron/GoWebFrameWire/providers/s3@v0.4.0       # S3 object signer
go get github.com/monstercameron/GoWebFrameWire/providers/sql/mcpfeed@v0.4.0
go get github.com/monstercameron/GoWebFrameWire/h3@v0.4.0                 # HTTP/3 listener for wire.Serve
go get github.com/monstercameron/GoWebFrameWire/acme@v0.4.0               # ACME certificates for wire.Serve
```

Use `@main` for the latest merged development APIs. The native server wraps `http.Handler` and supports graceful drain, protected routes, scoped identities, Werks session cookies and dependency probes. See the [server example](wire/example_native_test.go) and [tested upstream contracts](docs/upstream-fixtures.md). These APIs can change before v1.

The [fw adapter](docs/fw-adapter.md) validates application settings, reads protected HTTPS status and plans or applies reviewed SQL migrations. It builds separately so the Werks CLI and Wire root stay independent of the database drivers. Werks v1.15.0 integrates it through `fw check --wire`, `fw serve`, `fw status` and `fw migrate plan|apply` ([Werks PR #123](https://github.com/monstercameron/GoWebFrameWerks/pull/123)).

The adapter also runs a configured host gateway with `fw serve --wire gateway.json --app /absolute/path/to/fw-wire`. The gateway has its own listener, fixed per-host origins, independent concurrency limits and optional private management probes. See the [gateway manifest and trust boundary](docs/fw-adapter.md#gateway-mode).

The optional [MCP adapter](mcp/README.md) exposes selected Werks queries and actions through stateless Streamable HTTP. Actions require an independent human review page and application callbacks that check durable approval and commit the write safely.

The [draft stream](draft/stream.go) delivers typed suggestions with backpressure and cancellation. The [feed editor example](examples/draftreview/) stages validated results for review and groups approved edits into one Werks undo command. Publishing requires a separate confirmation.

For server-rendered pages, see [plain forms, htmx and HTMLeX](docs/html-fragments.md). The optional adapters use Werks nodes. A [tested example](fragment/submit_native_test.go) dispatches all three representations to one protected action.

## Stream access and rolling deploys on main

Construct a [delivery guard](delivery/delivery.go) with your authoritative credential revision lookup and stream access check. Pass `guard.HTTPOptions()...` to `s.Binding().HTTPHandler` inside `s.Wrap`. A revision change blocks the next queued SSE frame. Bind access to a fixed subscription scope and authorize changes of resource in the handler.

[`rollout.New`](rollout/window.go) shares a current build, grace deadline and tolerated builds across versioned routes. Use `window.Wrap` on HTTP API routes, `window.TunnelPolicy` with a Werks gRPC WebSocket server, or `window.WrapGRPC` at the authenticated upstream HTTP/2 service. The routed bridge forwards `fw-build` for compatibility. Keep bootstrap and hashed assets outside the API check. Retain previous assets with Werks `app.WithPreviousAssets` during grace.

## Routed gRPC tunnel on main

Pass [`tunnel.Config`](tunnel/tunnel_native.go) to `wire.WithTunnel` alongside `wire.WithAuthenticator`. Mount `s.Wrap` behind a host allowlist. Wire reserves `/_fw/grpc-ws`, requires a same-origin WebSocket offer, checks each registered method, and calls your delegator for a fresh service credential. Only allow application metadata the service can safely accept. Include `traceparent` to propagate a separate trace per call. Verify the delegation, tenant and resource at the upstream service. Call `s.Shutdown` with a drain deadline.

The bridge binds each socket to the verified principal's `GrantID` and `Revision`. After the session store commits logout or rotation, call `bridge.RevokeSession(grantID, revision)` to close every socket using that credential revision. Keep the authenticator backed by the same authoritative revocation state so a later handshake with the old grant is rejected. This also stops delivery on active sockets; a resource denial still ends only its OPEN. Per-OPEN admission and completion logs include the outer request ID, an opaque connection ID, the fixed method name and outcome/status. They exclude credentials, caller metadata and payloads. Set `tunnel.Config.Logger` to select the application logger.

The [routed bridge](tunnel/lifecycle_native_test.go) supports HTTP/1.1 Upgrade and RFC 8441 Extended CONNECT when the hosting HTTP/2 server enables `EnableConnectProtocol`. Set explicit public `AllowedOrigins`, and configure message, concurrency, stream and socket limits through `tunnel.Config`; share `grpcws.NewQueueBudget` among bridges in one application when they need an app-wide byte cap. Werks v1.18.0 supplies the real server and proxy Extended CONNECT support plus the per-OPEN admission and completion hooks. Go 1.28rc1 may require `GODEBUG=http2xconnect=1` on test peers. The bridge still does not replace application service checks for object ownership or shared quota. [The reference service test](tunnel/reference_service_native_test.go) sends direct HTTP/2 gRPC and tunneled calls to the same service policy and quota state, but cannot establish that a particular application uses those checks. Live delivery checks remain separate deployment work.

## Ordinary application WebSockets

Use [`socket.Handler`](socket/socket.go) on a dedicated application path. Set `PrincipalExpiry` to read the verified principal from request context (for Wire, use `identity.From`). The handler requires a same-origin `Origin`, a configured application subprotocol, a message-size limit and a concurrent-connection limit. Its callback owns application framing; it does not use `grpc-ws.v1` or share the reserved `/_fw/grpc-ws` route. The optional module supports HTTP/1.1 Upgrade and RFC 8441 Extended CONNECT when the hosting `http.Server` enables `HTTP2Config.EnableConnectProtocol`. Configure that setting independently on every HTTP/2 hop. See the [socket profile guide](socket/README.md).

## Host routing on main

Use [`gateway.New`](docs/api.md#host-routing) on a separate listener to host multiple apps. Each host gets its own fixed origin, readiness callback and optional Werks concurrency limiter. Call `g.Shutdown(ctx)` to drain traffic, including HTTP/1.1 upgrades and CONNECT tunnels. CONNECT dials only the configured upstream and forwards its authority as opaque application data. HTTP/2 Extended CONNECT remains unsupported on this hop.

## Outbound calls and compression on main

Use [`dependency.Do`](dependency/retry.go) only at the initiating dependency call. Its zero policy attempts the call once. Additional attempts require an explicit replay-safe operation, a deadline, a Werks retry budget and `MaxAttempts` greater than one. Use one breaker per dependency. Never stack this with retries in a client or proxy.

[`compresshttp.File`](compresshttp/compresshttp.go) selects precompressed static assets and, with `WithAlternate`, image formats by `Accept`. Mount `compresshttp.DecodeRequest` on routes accepting bounded gzip input. Streaming responses keep their own flush behavior. Wrap server-rendered pages with `compresshttp.Dynamic` to negotiate gzip, or brotli and zstd through `WithEncoder`, without holding back flushed output.

## Configuration inspection on main

Use [`config.Inspect`](config/report.go) with an application JSON reader and `config.Overrides`. Use the returned configuration only at startup. Pass `cfg.DrainDelay` to `wire.WithDrainDelay` and resolve secrets separately with `config.NewResolver`. Serialize only the returned report for diagnostics. It identifies the delay source, counts unresolved secret references and flags policies that still require runtime validation. The check never resolves credentials, opens a listener or applies migrations.

The Wire CLI adapter also includes a scoped HTTPS status client and offline migration planning. The Werks v1.15.0 command integration is described in the [adapter guide](docs/fw-adapter.md).

## Operator monitoring on main

Use [operator.New](docs/api.md#operator-monitor) for a private JSON snapshot and bounded live updates. It requires a declared operation, a current session revision and an application-specific operator check. The monitor reports dependency health, request and SSE counts, optional RPC and render pressure, and recent delegated activity for the operator's tenant. Keep public readiness probes separate.

The [console example](examples/console/) uses Werks and Widgets to display the typed operator stream and review local draft suggestions. Its Chromium test checks a live access revocation and the apply, undo and redo controls under a strict content security policy.

## Metrics, tracing and audit on main

Pass `wire.WithRPCMetrics(rpc.NewMetricsRegistry())` to `wire.New` and keep the registry to inspect completed calls and in-flight counts. For SSR, create a separate [render registry](metrics/observer_native.go) with `metrics.New("feed")` and pass `app.WithObserver(registry.Observer("feed"))` to the Werks handler. Use fixed labels. Unregistered names share one bucket. Restrict snapshots to authorized operators.

Use `trace.Wrap(s.Wrap(handler), false)` to propagate a W3C version-00 trace with local sampling disabled. The outer wrapper replaces inbound trace headers and removes baggage and vendor state. Read `rpc.TraceFromContext(ctx)` in handlers. Each RPC invocation gets its own span ID. Use `trace.InjectHTTP(ctx, req.Header)` and attach the returned context to an outbound request. The caller owns exporting spans and metrics.

For mandatory auditing, call `audit.Before(ctx, op, sink, effect)` **after** checking resource access. It records an attempt and blocks the effect on sink failure, cancellation or credential expiry. Use the same application transaction for both writes when they must commit together. The [protected action test](wire/telemetry_native_test.go) shows the separate audit sink and diagnostic logger.

## Rendering on main

Use [`render.New`](render/admission_native.go) to configure a Werks concurrency limiter for each resolved page pattern. Pass `app.WithSSRAdmission(admission)` to `app.New`; `Route.RenderTimeout` bounds queue wait and loader/render work with the context-aware admission API in Werks v1.18.0. Add `app.WithSSRObserver(admission.ObserveSSR)` to collect loader duration. Unconfigured patterns fail closed. For pages that can start without loader data, supply a static, data-free `Shell` and wrap the page handler with `admission.Wrap`. Only a live GET rejected by that route's limiter before commitment can receive the shell, with `private, no-store` headers.

For private pages, use [`render.WithPrivateScope`](render/scope_native.go) with the verified request context, a trusted session record ID, locale and build. Its component cache scope also includes identity and permission revision. Propagate the returned context into buffered and streamed rendering and call `render.SetPrivateHeaders` before writing. Keep credentials and private claims out of browser-visible state.

## Signed uploads on main

Use [`object.New`](docs/api.md#file-storage) with the [S3 provider](providers/s3/README.md), a [PostgreSQL repository](providers/sql/README.md#postgresql-upload-metadata) or equivalent, and a resource authorizer. Start a create-only PUT, verify the stored size, media type and version with `Complete`, and issue downloads for that version only. Run `Cleanup` from a bounded worker. The [HTTPS fixture](object/http_test.go) demonstrates the provider contract; the S3 module has a real MinIO integration test.

## SQL pagination on main

The optional [SQL module](providers/sql/README.md) contains PostgreSQL, MySQL and file-backed SQLite adapters, explicit migrations and a shared feed repository. Its drivers stay out of the root module.

Configure [`store.ReaderConfig`](store/store.go) with two ordered list statements. For example, the first page can use `WHERE tenant = ? ORDER BY id LIMIT ?`. Set `ListAfterSQL` to the same selection with `WHERE tenant = ? AND id > ? ORDER BY id LIMIT ?` and return the last ID from `AfterArgs`. Use the driver's parameter syntax. Both queries must apply the same authorization filters. The reader verifies the cursor against the tenant, principal scope, query, order and expiry before issuing continuation SQL.

## Testing on main

Use `wiretest.New` and `wiretest.Invoke` to exercise registered procedures with a test caller. [The scoped reader example](wiretest/wiretest_test.go) uses `wiretest.NewMemoryReader` and the bounded cache to test isolation. Fixture cursors are unsigned. Exercise authenticated pagination and durable transactions separately against the chosen database.

## Werks integration on main

Use the same application-owned query and Go types in the client and server. This example assumes one query, an authenticator, an admission check and an existing Werks router.

```go
op, err := identity.NewOperation(shared.LoadFeed.Name())
if err != nil {
	return err
}
w, err := wire.New(
	wire.WithRegistry(shared.RPC),
	wire.WithAuthenticator(appAudience, authenticator),
	wire.WithProcedure(shared.LoadFeed, loadFeed, mayReadFeed),
	wire.WithLimits(op, wire.WithTimeout(2*time.Second)),
	wire.WithLogger(logger),
)
if err != nil {
	return err
}
a := app.New(mux, app.WithRPC(w.Binding().RPCRegistry()))
opts := append([]app.HandlerOption{app.WithHealthChecks("/healthz", "/readyz")}, w.HealthOptions()...)
handler := w.Wrap(a.Handler(opts...))
```

Serve `handler` through your HTTP server. Call `w.BeginDrain` before HTTP shutdown and `w.Shutdown` under the same fresh deadline to flush diagnostics. Use `w.Binding()` for local `rpc.Invoke`. The [integration test](wire/integration_native_test.go) shows how to charge once when a protected route invokes the same query. The typed service still [checks each resource](ideas.md#one-policy-across-transports). Register SSE streams with `wire.WithStream` and uploads with `wire.WithUpload`. Keep the canonical `/_fw/rpc/` path inside `w.Wrap` for admission before reading the body or opening a stream. For progressive forms, use `wire.WithForm` and mount `w.FormHandler(proc.Name)` at `proc.Endpoint` inside the same wrapper. The [form tests](wire/form_native_test.go) exercise both form and JSON dispatch.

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
- [Operator runbook](docs/operations.md) covers backup and recovery, a PostgreSQL restore drill, credential rotation and incident response.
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

Production operators: see the [support matrix](docs/support-matrix.md), [public contracts](docs/contracts.md), and [operator runbooks](docs/runbooks/README.md). These records distinguish tested behavior from unqualified deployment paths.

Run `go run -C site -tags production .` from the repo root to render [docs/api.md](docs/api.md) as static HTML. Open `site/dist/index.html`. The site builds in its own Go module. See [contributing](CONTRIBUTING.md), [support](SUPPORT.md), [security](SECURITY.md), [changelog](CHANGELOG.md) and the [MIT license](LICENSE).
