# Changelog

## 0.5.0

This release changes no Go API and needs no migration.

- Rehearse a rolling update and a rollback on every pull request. Two instances change release under active writes, subscriptions and a delegated approval, with a lost reply, ended notifications, a killed instance and an expired client build.
- Test three exact Werks and Widgets tuples, up to Werks v1.21.0 and Widgets v0.20.1. The Werks floor stays v1.18.0.
- Run the released Werks feed template unmodified on two race-built instances, and refuse local replacements, mismatched versions, secrets, edited generated files and missing boot assets.
- Require a changed exported signature to fail its consumer.
- Correct the Werks floor and tested versions in the compatibility pages. The repository check now compares the floor with `go.mod`.
- Add client build windows and replica failure to the deployment runbook.

## 0.4.0

- Add `wire.Serve`, which binds HTTP/1.1, HTTP/2, h2c and optional HTTP/3 listeners, redirects plain HTTP while keeping probes, reloads certificate files and drains in a fixed order. The new `h3` and `acme` modules keep quic-go and autocert out of the root.
- Nested `Wrap` calls of one `Server` admit and log a request once.
- Send `Retry-After` and `Connection: close` on refusals while draining. Add `WithRetryAfter` and `WithUnavailable`.
- Log method, path, protocol, bytes and content encoding for each request. The path is new in the log and never includes the query. Panic records now carry the panic type and stack, but not the value. Add `WithAccessLog`, `WithPanicHandler` and `DroppedLogs`.
- Keep HTTP/2 Extended CONNECT tunnels and sockets open until their session expires. Before, the host server's `ReadTimeout` or `WriteTimeout` cut them off.
- Add content ETags, file options, `Accept` negotiation and dynamic compression to `compresshttp`.
- Add `Server.RevokeSession`, which closes tunnels opened through `WithTunnel` for one grant revision.
- Add `tunnel.Config.Recheck` to check authorization again when a response is delivered.
- Document that the tunnel's queue limits count each message's 5-byte gRPC header, so `MaxStreamQueueBytes` must be at least `MaxMessageBytes` + 5.
- Add `tunnel.Config.CallTimeouts`, `StreamIdleTimeout` and `SocketIdleTimeout`. All are off by default. Before, a quiet call or socket stayed open until its session ended.
- Add `wire.NewHTTPServer` and `ConfigureHTTPServerTimeouts` for apps that run their own `http.Server` with bounded headers, reads and idle connections.
- With `WithRPCMetrics`, return a fixed error for a handler panic instead of panicking again.
- Accept a `dependency.Policy` without a breaker, and return an error for a nil context. Both panicked before.
- Test two instances through a PostgreSQL outage that begins with a lost commit acknowledgement: readiness, event cursors, cache trust, revocation and replay.
- Test the loss of a worker process at its job lease, and render admission at the reference limits.

## 0.3.0

- Require GoWebFrameWerks v1.18.0. Wire serves and proxies the grpc-ws tunnel over HTTP/2 Extended CONNECT, with a Chromium test of a two-hop reference ingress.
- Run SSR admission after guards and before loaders, pass route render deadlines to loaders, and scope private component caches by user, session, locale, build and permission revision.
- Authorize every tunnel OPEN against registered methods with fixed route targets. A rejected OPEN never dials a backend.
- Add `examples/quickstart`, a production-shaped server you can copy, and `docs/getting-started.md`.
- Add a support matrix, a contracts document and operator runbooks under `docs/`, with a check that keeps their links valid.
- Fix CI: the consumer-install step and the fuzz job now point at the moved package paths.

## 0.2.0

Breaking: the `wire` package moved out of the repository root.

- Import `github.com/monstercameron/GoWebFrameWire/wire` instead of `github.com/monstercameron/GoWebFrameWire`. The package name and every identifier are unchanged, so only the import path changes. The repository root now holds only `go.mod`, documentation and `VERSION`.
- The `mcp`, `providers/sql`, `providers/sql/mcpfeed` and `providers/s3` modules and the console example import the new path and pin one Wire commit.
- Add `fw serve` gateway mode, a single-process rehearsal of two isolated Werks apps, and a PostgreSQL crash-and-recovery test with two readers.

To migrate, replace the import path, then run `go get github.com/monstercameron/GoWebFrameWire/wire@v0.2.0` and `go mod tidy`.

## 0.1.0

First tagged release for building applications. The APIs can still change before v1.

- Require GoWebFrameWerks v1.16.0 and Go 1.28rc1 or newer.
- Tag the root module as `v0.1.0` and the optional modules `mcp`, `providers/sql`, `providers/sql/mcpfeed`, `providers/s3` and `socket` as `<path>/v0.1.0`, so each can be fetched with `go get`.
- Include everything since draft.42: application WebSockets over HTTP/2 Extended CONNECT, session revocation and per-OPEN trace logging in the tunnel, a local pressure soak with fuzz targets and a defensive review, and local budget and revocation evidence.

## 0.1.0-draft.42

- Require GoWebFrameWerks v1.16.0. Carry per-socket and per-app byte budgets into the routed gRPC-WebSocket proxy so a stalled call is rejected while fast calls on the same connection keep moving, and record compressed browser message sizes in `PROTOCOLS.md`.
- Add an ordinary application WebSocket profile, CONNECT tunnels in the gateway and a separate `providers/s3` module with a request signer tested against MinIO.
- Record module ownership and Werks floors, pin nested modules to one Wire tuple, and check that tuple in CI. Fix the compatibility workflow so it runs against exact Werks and Widgets refs on the Wire toolchain.
- Prove typed and legacy tunnel contracts with compile-negative and previous-client tests, recheck native and tunnel calls in the reference service, complete MCP conformance and shared session lifecycle checks, and verify that fragment responses keep events isolated.

## 0.1.0-draft.41

- Require GoWebFrameWerks v1.15.1. Coordinate readiness withdrawal and HTTP drain, and certify the htmx and HTMLeX profiles through a real proxy, including compressed responses and per-user isolation.
- Add a compatibility workflow that tests Wire against exact Werks and Widgets refs.
- Prove that a request is never replayed across the middleware chain, gateway or retry helper, and that middleware streams over HTTP/2.
- Run the PostgreSQL restore drill in CI and extend outbox recovery tests. Cover MCP token audiences, the shared session lifecycle across two instances, interrupted draft streams, operator trace correlation, local budget measurements, trust-boundary checks, fuzz targets and connection-pressure tests.

## 0.1.0-draft.40

- Add `pgcache.Cache.Run`, which polls every invalidation stream on a fixed interval so a replica with no live subscriber is stale for at most one interval plus a catch-up. Verify that bound on two PostgreSQL replicas, and verify single-use tool approvals across two pools.

## 0.1.0-draft.39

- Verify SQLite feed persistence across pool restarts, both MySQL affected-row modes and safe RPC responses for duplicate writes on every SQL provider.

## 0.1.0-draft.38

- Add an opt-in PostgreSQL restore drill for approved feed writes, post-backup grant revocation, safe replay and transactional schema rollback. Document recovery, credential rotation and incident handling for operators.

## 0.1.0-draft.37

- Bind Werks render queries through `Server.SSROptions` and reject RPC actions from GET, HEAD and deferred renders.
- Apply client limits to public procedures, validate dimensions before debiting quota and separate stream admission time from subscription lifetime.
- Exercise multipart spooling limits and cleanup, shared capacity, single-debit dispatch and stream deadlines.

## 0.1.0-draft.36

- Add ordered PostgreSQL claims and a trace-linked feed summary worker with graceful drain and crash recovery. Drain old summary jobs before changing the example payload format.
- Reserve payment dispatch once across replicas. Migrate existing example intents as already dispatched and reconcile unknown outcomes before taking further action.

## 0.1.0-draft.35

- Verify logged external origins and denial before reading a cookie-authenticated request body. Exercise application-owned opaque service credentials over HTTPS, including scope and audience checks.

## 0.1.0-draft.34

- Add the optional `fw-wire` v1 subprocess adapter for static application checks, authenticated status, offline migration planning and explicit apply. Keep the three SQL drivers in the nested provider module.

## 0.1.0-draft.33

- Share configuration validation with redacted inspection, preserving explicit zero overrides and rejecting invalid Unicode file references.
- Add internal adapters for scoped HTTPS operator snapshots and offline SQL migration plans with explicit application against a live ledger. Werks CLI wiring remains pending.

## 0.1.0-draft.32

- Add an isolated Werks and Widgets console with a live operator dashboard, reviewed local draft changes, undo and redo, and a Chromium test of session revocation under a strict content security policy.

## 0.1.0-draft.31

- Add authenticated per-app JSON and live operator snapshots with revocation checks, bounded subscriptions and tenant-filtered delegated activity.
- Measure active SSE handlers, readiness outcomes and render admission, overload fallback and first-byte timing.

## 0.1.0-draft.30

- Add cancellable, bounded typed draft streams and a feed editor example with validated suggestions, grouped Werks undo and explicit publication and compensation.

## 0.1.0-draft.29

- Exercise delegated MCP posting across two Wire servers and independent PostgreSQL pools, including human confirmation, lost responses and revoked replay.

## 0.1.0-draft.28

- Add opt-in MCP actions with typed projections, protected admission on each round trip and URL-based human review. Bind PostgreSQL feed approvals to the exact resource audience and verified grant.

## 0.1.0-draft.27

- Bind adapter admission to exact protected Werks declarations. Resolve confirmed PostgreSQL approvals across instances and reauthorize replay without trusting echoed input.

## 0.1.0-draft.26

- Persist scoped upload intents and verified versions in PostgreSQL. Enforce expiry during completion and fence competing cleanup workers with expiring leases.

## 0.1.0-draft.25

- Add a private, session-authenticated PostgreSQL review page. Exercise human confirmation before two-pool feed commits and verify the SDK's stateless URL elicitation flow independently.

## 0.1.0-draft.24

- Add provider-neutral, scoped signed uploads, atomic completion, version-pinned downloads and leased cleanup. Verify the HTTP contract with a local TLS storage fixture.

## 0.1.0-draft.23

- Route explicit hosts with independent Werks limits, trusted forwarding, aggregate readiness and drain. Test HTTP/1.1 upgrades and TLS HTTP/2 response trailers across real connections.

## 0.1.0-draft.22

- Add the optional MCP module with stateless HTTP discovery, delegated bearer authentication, scoped tool lists and typed query projections through the active Werks binding.

## 0.1.0-draft.21

- Replay transactional cache invalidations across replicas. Demonstrate atomic feed commits and signed webhook reconciliation against disposable databases.

## 0.1.0-draft.20

- Append ordered events and scheduled jobs in the application transaction. Add bounded retention, LISTEN wake-ups with polling fallback, worker leases and fenced job completion.

## 0.1.0-draft.19

- Add PostgreSQL grant revisions, transactional grant checks and single-use approvals bound to the exact reviewed input. Exercise rollback and authorized replay across independent pools.

## 0.1.0-draft.18

- Share revocable Werks sessions, fixed-window quotas and transaction-bound operation replay across PostgreSQL-backed replicas. Keep table creation explicit.

## 0.1.0-draft.17

- Add optional PostgreSQL, MySQL and file-backed SQLite adapters and a tenant-scoped reference feed with revision checks.
- Plan and run explicit migrations against an ordered checksum ledger. Exercise disposable PostgreSQL and MySQL servers in CI.

## 0.1.0-draft.16

- Apply per-route Werks SSR limits after guards with optional static shell fallback on overload. Keep ordinary failures and committed streams intact.
- Scope private component caches by verified identity, session, authorization revision, locale and build.

## 0.1.0-draft.15

- Correct SQL keyset pagination. Development callers must now set `ReaderConfig.ListAfterSQL` with placeholders for tenant, cursor values and limit. `ListSQL` handles the first page only. Reject invalid UTF-8 before serializing scope claims.

## 0.1.0-draft.14

- Use Werks v1.14.2 for the server and transport peers to preserve early replies. Retain the independent v1.13.1 contract probe.
- Check the routed gRPC response media type, HTTP result and terminal status without buffering messages. Reject conflicting or missing status.

## 0.1.0-draft.13

- Collect bounded Werks SSR outcomes and durations. Settle RPC metrics even when a handler panics.
- Add scoped, paginated in-memory reader fixtures for protected procedure and cache tests.

## 0.1.0-draft.12

- Added Werks SSE checks before admission and delivery. A changed credential revision discards queued events.
- Added a shared build window for HTTP, Werks grpcws and authenticated HTTP/2 gRPC service routes. A retired client receives the Werks reload signal without replaying a write.
- Cache waiters now honor cancellation even when the shared fetch completes concurrently.

## 0.1.0-draft.11

- Added `wire.WithTunnel` with same-origin Upgrade, explicit grpc-ws.v1 negotiation, per-OPEN authorization, closed HTTPS routing and delegated service credentials.
- Enforced TLS HTTP/2 upstream. Verified distinct trace parents, per-call cancellation and drain on a shared WebSocket.
- Added fixed wire-format vectors and fuzz seeds for the seven Werks v1 frames.

## 0.1.0-draft.10

- Added `dependency.Do` for explicit outbound retries with a shared deadline, Werks budget, optional breaker and jitter. Calls make one attempt by default.
- Tightened static asset encoding negotiation and exercised SSE delivery through a live reverse proxy.
- Exercised slow and fast streams sharing one WebSocket, application queue rejection and credit recovery on reset, cancellation and disconnect.

## 0.1.0-draft.9

- Added synchronous `audit.Before` acknowledgements with verified actor IDs and a safe 503 on provider failure.
- Added opt-in `trace.Wrap` and `trace.InjectHTTP` using Werks trace contexts. Access logs carry valid trace IDs and RPC calls receive separate child spans.

## 0.1.0-draft.8

- Added an opt-in Chromium test for a shared Go unary call over two HTTP/2 Extended CONNECT hops and a direct native request to the same service.
- Verify the Wasm caller in CI and reject missing, ambiguous or failed terminal status before returning unary data in the fixture.

## 0.1.0-draft.7

- Added `wire.WithBoundary` to resolve trusted peers before authentication and record rejected requests.
- Access logs include the validated external origin and forwarding decision. Recording the resolved IP requires `LogClientIP`.
- Boundary middleware now passes the validated host to handlers, strips forwarding and common proxy identity headers and rejects ambiguous origins. Read `app.PeerFrom` and `identity.From` for attribution.

## 0.1.0-draft.6

- Added typed form, upload and SSE registration to each Wire server's Werks binding.
- Admit protected streams and uploads once at the canonical HTTP path. Keep the request deadline bounded by credential expiry.
- Added batch, SSR, local, multipart and form dispatch regression tests.
- Exercised generated protobuf messages over native gRPC and the Werks tunnel in all four streaming modes.

## 0.1.0-draft.5

- Added optional `fragment`, `htmx` and `htmlex` packages for Werks HTML responses.
- Added representation negotiation, private cache defaults and progressive HTMLeX delivery.
- Exercised one protected action from ordinary and enhanced forms. Added opt-in Chromium checks through a reverse proxy.

## 0.1.0-draft.4

- Added a native HTTP server, graceful draining, Werks probes, bounded diagnostics and strict configuration.
- Added credential and session adapters, operation and resource checks, admission limits and safe public errors.
- Added scoped SQL reads, signed pagination, a process-local typed cache and HTTP compression helpers.
- Pinned Werks v1.13.1 and added isolated native gRPC, ingress and Widgets compatibility fixtures.
- Added a clean public installation check and module discovery for CI.

## 0.1.0-draft.3

- Added `wire.Chain`, an HTTP example and tests for middleware order and short-circuiting.
- Documented the module boundaries, compatibility policy and proposed trust model.
- Added unmeasured resource targets and arithmetic checks for conflicting budgets.

## 0.1.0-draft.2

- Mapped [Werks prerequisites](docs/v1.md#a-fix-werks-first) to owners and tests. Split method admission from resource checks and made deadlines, fleet quotas, replay and live revocation explicit.
- Defined [ingress routing](PROTOCOLS.md#reference-deployment), build retirement, trace propagation and compression. Added [HTML fragment profiles](docs/html-fragments.md) for htmx and HTMLeX.
- Added [application profiles](docs/v1.md#web-app-profiles), explicit public admission, registry validation and transactional approvals.
- Prioritized [agent workflows](docs/agent-workflows.md) around streaming draft review, safe undo and reproducible failures.
- Proposed [opt-in MCP tools and guarded server rendering](docs/mcp-ssr.md) with shared procedure authorization and cross-instance approval tests.
- Separated the app and gateway proposals, assigned shared capabilities to Werks, and documented the two-instance [v1.0 release rehearsal](docs/v1.md).

## 0.1.0-draft.1

- Published the initial GoWebFrameWire API proposal, protocol notes and Pages reference.
- Added a standalone documentation build using GoWebFrameWerks and GoWebFrameWidgets.

The draft version identifies the design under review. There is no Wire server release yet.
