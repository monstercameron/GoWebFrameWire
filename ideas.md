# GoWebFrameWire ideas

**First priority** — Let a Go WebAssembly client and a native Go client call the same service using the same Go types. The browser uses gRPC tunneled through WebSockets. The native client uses gRPC over HTTP/2.

The [v1.0 acceptance plan](docs/v1.md) is the release checklist. Start with [Werks prerequisites and owners](docs/v1.md#a-fix-werks-first). The [API](docs/api.md) and [transport plan](PROTOCOLS.md) describe proposals. The v1 demo requires the protected Widgets dashboard, two instances and verified HTTP/2 on both tunnel hops. HTTP/3 at the ingress, gRPC-Web and WebRTC come later.

## Make Wire feel like Werks

**Design test.** Add admission and deadlines at the server entry point without changing shared Go types or browser code. Keep existing authorization in typed handlers. Adding protected resources to an unguarded example also requires a service check.

### The same feed with and without Wire

These fragments adapt Werks' [shared feed procedures](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/examples/06-fullstack-rpc-ssr/shared/rpc.go) and [server registration pattern](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/examples/06-fullstack-rpc-ssr/server/main.go). Assume the application supplies a configured `mux`, trusted `appAudience`, handlers, assets, providers and policy. The `wire` names and `rpc.NewBinding` are proposals. Use the feed example’s types in a two-operation registry. Assume `mayReadFeed` and `maySubscribe` are app-supplied method checks and the handlers already guard their resources.

**Werks today**

```go
a := ui.NewApp()
rpc.Handle(a, shared.LoadFeed, loadFeed)
rpc.HandleStream(a, shared.LiveEvents, liveEvents)

handler := a.Handler(app.WithAssets(files))
return app.ListenAndServeContext(ctx, addr, handler)
```

**With Wire handling identity and admission**

```go
binding := rpc.NewBinding(shared.RPC)
a := app.New(mux, app.WithRPC(binding))
rpc.Handle(a, shared.LoadFeed, loadFeed)
rpc.HandleStream(a, shared.LiveEvents, liveEvents)
w, err := wire.New(
	wire.WithRegistry(a),
	wire.WithAuthenticator(appAudience, authenticator),
	wire.WithAdmission(shared.LoadFeed, mayReadFeed),
	wire.WithAdmission(shared.LiveEvents, maySubscribe),
	wire.WithLimits(shared.LiveEvents, wire.WithTimeout(2*time.Second)),
	wire.WithLimits(shared.LoadFeed,
		wire.WithRate(wire.PerSubject, rateLimiter),
		wire.WithConcurrency(concurrencyLimiter),
		wire.WithTimeout(2*time.Second)),
	wire.WithLogger(logger),
)
if err != nil {
	return err
}

handler := a.Handler(app.WithAssets(files))
return app.ListenAndServeContext(ctx, addr, w.Wrap(handler))
```

Register every reachable handler before `wire.New`. Each instance gets its own binding. The shared declarations stay unchanged. `WithRegistry` installs admission once and seals the inventory using proposed Werks hooks. `w.Wrap` records the identity outcome. Explicitly public procedures use `WithPublic` and can serve anonymous visitors. Reserve `rpc.PublicCacheable` for identity-independent output. [RPC middleware](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/server_native.go#L41-L56) gets a `*rpc.Call` and decoded input as `any`. Map name and kind to a validated registration in this app. Check method access, quotas and time there, including SSR and each batch entry. A request ID or submitted post ID proves no access to a post. [Typed handlers](#one-policy-across-transports) enforce resource checks. This short example omits the [production drain sequence](#rolling-updates-and-shutdown).

### API conventions

Follow the [Werks API naming guide](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/docs/api-naming.md) across every Wire package, including exported provider interfaces.

| When a developer wants to… | Proposed spelling | Convention |
| --- | --- | --- |
| Create an instance | `wire.New(opts ...Option) (*Server, error)` | Use `New` for the primary object and `With…` for options. Validate incompatible settings at construction. |
| Configure a procedure | `wire.WithLimits(shared.LoadFeed, wire.WithTimeout(2*time.Second))` | Use the proposed sealed Werks descriptor. Keep policy registration local to the server instance. |
| Read the verified identity | `principal, ok := identity.From(ctx)` | Follow `router.From(ctx)` for context lookups. Handle an absent identity explicitly. |
| Use typed storage | `store.Reader[shared.Post]` | Accept a scoped collection from a provider. Put the application type on the collection once. |
| Load a cached value | `posts.Load(ctx, key, ttl, fetch)` | Put context first, then values, then the callback, then any variadic `opts`. |
| Return a public error | `rpc.Error(http.StatusConflict, code, message)` | Preserve the Werks error type and its field errors. |

Use one spelling per operation. Keep `rpc.Query`, `rpc.Action`, `rpc.Stream`, `rpc.Handle` and `rpc.HandleStream`. Changing a compatible reader or cache provider affects construction only. SQL writes, locking and migrations can change with the engine.

Keep request-scoped server reads such as `collection.Read(ctx, key)` distinct from reactive UI reads. A Widgets dashboard should consume Werks' existing `Get(t)`, `Peek()`, `IsLoading(t)` and `Err(t)` conventions. Server providers never need an `*rx.Track`.

## Programmable middleware flows

Use the familiar Express pattern of ordered middleware, route groups and early exits. In Go each step wraps an `http.Handler`. Call `next.ServeHTTP(w, r)` once to continue, return after writing a rejection, and use `defer` for cleanup. A plain `if` can select between handlers prepared at startup.

### One proposed helper

```go
// Chain wraps next so middleware runs in the order supplied.
func Chain(next http.Handler, middleware ...func(http.Handler) http.Handler) http.Handler {
	for i := len(middleware) - 1; i >= 0; i-- {
		next = middleware[i](next)
	}
	return next
}
```

Compose once when registering routes. With `wire.Chain(handler, a, b)`, requests enter A, then B, then the handler. Deferred work runs in reverse order. If B stops the request, A still finishes. An empty chain returns the original handler. Avoid a mutable request bag, a custom router or a separate error callback.

### Whole app, route group and single operation

This sketch uses a standard `http.ServeMux` and application-supplied handlers. The nested mux receives the original path. Werks' [HTTP rate limiter](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/traffic_ratelimit_native.go) already exposes a compatible `Wrap` method.

```go
edit, err := w.Protect(editOperation, editPost)
if err != nil {
	return err
}
api := http.NewServeMux()
api.Handle("GET /api/posts/{id}", readPost)
api.Handle("PUT /api/posts/{id}", edit)

root := http.NewServeMux()
root.Handle("/api/", wire.Chain(api, requireSignIn, limiter.Wrap))
root.Handle("/", a.Handler())

handler := wire.Chain(root, app.ResolvePeer(trusted...), accessLog, recoverPanics, w.Wrap)
```

The proposed Werks `app.ResolvePeer` runs before logging and routing. The API group requires sign-in. Declare `editOperation` with `wire.WithOperation(editOperation, mayEdit)` at startup, or reuse `identity.ForProcedure(shared.EditPost)` with its existing admission check. `w.Protect` applies the operation check before the PUT reads a body. The typed service loads the actual post using the verified tenant and calls `identity.Require` with the same operation. The other paths retain their own public or protected policies.

### Pick the right scope

- **HTTP request** — wrap once for logging, recovery and request identity. Preserve streaming, upgrades, trailers and cancellation. Never invoke the rest of the chain twice to retry a request.
- **Werks procedure** — let `WithRegistry` install `rpc.WithMiddleware` for method admission, including batched calls and SSR dispatch. A stream enters the chain once. Keep `rpc.StatusError` and typed field errors intact.
- **Tunnel stream** — let `WithTunnel` install `grpcws.Server.Use` on the typed server. A WebSocket upgrade runs HTTP middleware once. Authorize every stream at its terminating service or through an explicit bridge hook.

## Make Werks compatibility the standard

Preserve shared Go types across providers. Keep provider-specific work inside adapters and application repositories. Reuse a Werks interface where it meets the required behavior and run the same contract tests against each provider.

The inventory distinguishes current Werks v1.10.0 APIs from proposed integration work. Check [the prerequisite table](docs/v1.md#a-fix-werks-first) before relying on any hook. Verify the inventory again when Werks changes.

| Werks integration | What Wire should provide or preserve |
| --- | --- |
| `app.App.Handler`, SSR, hydration, assets and PWA | Mount a standard handler or forward to an app process. Preserve streaming, content negotiation, CSP nonces, cookies, redirects and cache headers. |
| `auth.Session[U]`, `auth.SessionState[U]`, `auth.RequireAuth` | Populate browser-safe session state from verified server identity. Enforce access independently on the server, including direct requests and SSR. |
| `auth.CookieCodec[U]`, `auth.SessionStore[U]`, passkeys and lockout | Offer a Werks session provider, durable session storage, challenge lifecycle and login throttling. Keep external identity providers interchangeable. |
| `rpc.WithMiddleware`, queries, actions, forms, uploads and SSE | Carry verified identity through HTTP and in-process SSR. Apply policy per operation, including each call in a batch. Preserve validation errors, CSRF protections and cancellation. |
| `grpcws.Server.Use`, `grpcws.NewUpstreamProxy`, native gRPC | Apply the same identity and policy rules to each logical call. Preserve deadlines, status and trailers across transports. |
| `db`, `rpc.IdempotencyStore`, application and RPC caches | Use SQL transactions for durable replay. The current result store alone cannot claim an operation atomically. Authorize before sharing results. |
| `app.Observer`, request IDs, logging, health checks and shutdown | Correlate requests and streams, redact sensitive data, expose readiness and coordinate draining. |

Keep provider configuration per application. Verify required capabilities at startup and reject incomplete protected routes. Add optional capabilities through separate interfaces so existing implementations keep compiling. A provider swap must preserve error meanings, isolation, cancellation and revocation guarantees.

## One procedure for a page and an agent

Use [the same feed contract](docs/mcp-ssr.md) for browser RPC, server-rendered data and selected production MCP tools. Keep identity, resource authorization and business logic in the app. Give the browser and the agent independently reviewed views of the result.

- **Render a feed.** Configure a dedicated Werks limiter after route guards. Allow an empty shell only on eligible GETs before commitment. Scope private components by verified identity and authorization revision. Keep loader output safe for hydration.
- **Read a feed.** Expose `shared.LoadFeed` explicitly as `feed_read`. Use the official Go SDK in an optional adapter. Verify the OAuth client and delegated user, then authorize the same query. Leave developer tools in `fw`.
- **Post once.** Expose `shared.CreatePost` as `feed_post` only with a durable operation ID and trusted confirmation. A user approves the exact post in the app. Recheck access and consume the approval in the write transaction on either instance.

The [API proposal](docs/api.md#production-mcp) sketches the bindings. Follow the [MCP resource and Origin rules](docs/mcp-ssr.md#production-mcp) and [conformance tests](docs/v1.md#d-render-the-feed-and-expose-two-agent-tools).

## Agents building and using the same app

The [16 agent ideas](docs/agent-workflows.md) share one test case. Ask an assistant to shorten a post. Edit the text while it streams. A late response must leave the human edit intact.

1. **Make the assistant useful.** Reuse Werks streams, Widgets Conversation and the typed form. Show a separate candidate, highlight changes and group accepted field edits as one undoable local command. A committed change needs an explicit authorized revert with a revision check. Keep provider SDKs behind an application-owned interface.
2. **Make the failure reproducible.** Extend the existing recording, replay and causal tools in `fw`. Generate real fixtures and assertions for late responses. Require the same test to fail before the repair and pass afterward.
3. **Make repeated work mechanical.** Generate optional scaffolds from shared Go declarations. Keep hand-written code intact, tool exposure explicit and type-checked fixes separate from advice. Explore bounded action sequences and preserve failures as replays.

Keep operator MCP separate and read-only initially. Treat presence, embedded UI, semantic controls and vector search as opt-in experiments. The [API example](docs/api.md#assistant-drafts) and [feed checks](docs/v1.md#assistant-draft-in-the-reference-feed) define the first experiment.

## Authentication, authorization and tokens

**Authentication** establishes who is calling. **Authorization** decides whether that caller may perform a specific action on a specific resource in a tenant. An authenticated connection can carry calls with different permissions.

### Proposed provider contracts

Each row is a separate capability. The token issuer, verifier, refresh and revocation signatures remain optional sketches beyond the v1 API. Use one typed outcome for identity and token decisions. Adapters retain provider-specific errors for redacted diagnostics.

| Capability | Proposed interface method | Possible implementations |
| --- | --- | --- |
| Authenticator | `Authenticate(ctx, credential, audience) (Principal, Outcome)` | Werks session cookie, verified service identity, external identity provider |
| Authorizer | `Authorize(ctx, principal, operation, resource) Outcome` | Use one server-owned operation derived from a procedure or declared for a route or job. The service supplies a verified `identity.Resource[shared.Post]`. |
| Session store | Existing [`auth.SessionStore[U]`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/auth/session_native.go) with `Get`, `Put` and `Delete` | Werks memory store for tests, shared durable store for multiple instances |
| Token verifier | `Verify(ctx, token, requirements) (Principal, Outcome)` | Opaque token lookup, trusted issuer's signed access token |
| Token issuer | `Issue(ctx, grant) (TokenSet, Outcome)` | Local issuer or delegated authorization service |
| Refresh manager | `Rotate(ctx, refreshToken) (TokenSet, Outcome)` | Atomic single-use exchange with replay detection |
| Revoker | `Revoke(ctx, grantID) Outcome` | Durable grant registry or provider revocation endpoint |
| Audit sink | `Record(ctx, event) error` | Structured log or externally managed audit trail |

An application that only validates tokens issued elsewhere should need no signing keys. Keep the subject, issuer, verified tenant membership, granted scopes and expiry in a server-side principal. Reuse the application's shared `U` for safe user data. Keep raw credentials, refresh tokens and private claims out of browser state, SSR boot data, URLs and logs.

### One policy across transports

1. **Identify the caller.** Each route declares its accepted credential types and expected audience at startup. Reject tokens crossing between the app and MCP even on the same host. Never trust the request to choose the expected audience. Reject ambiguous credentials. A worker uses `w.Authenticate` with a service credential. The in-app assistant uses `w.Delegate` to narrow a live session. For Werks cookies use `CookieCodec.VerifyRequest` so an unavailable session store can be distinguished from an invalid session. Validate browser WebSocket origins and preserve Werks' CSRF checks on cookie-authenticated mutations.
2. **Admit the method.** Bind the app registry to the typed descriptor at startup. Use `wire.WithTunnel(srv)` to install the typed tunnel interceptor during startup. The [upstream bridge](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/grpcws/proxy_native.go) needs a separate OPEN hook. Strip caller identity metadata and authenticate the service hop. The destination service enforces the same method policy for native and bridged calls.
3. **Require explicit permission.** Deny by default. Only `identity.Allow()` permits execution. A single opaque outcome represents allow, coded denial, missing identity or unavailable. Its zero value fails closed. Missing or invalid credentials map to HTTP 401 and gRPC `Unauthenticated`. A denied action maps to 403 and `PermissionDenied`. An unavailable required provider blocks execution and maps to 503 and `Unavailable`.
4. **Authorize the object.** In the typed service, resolve the record within the verified tenant. Before returning a value or making a change, call `identity.Require(ctx, editOperation, resource, authorizer)` with an authoritative `identity.Resource[shared.Post]`. Return its error immediately on failure. For creates authorize the parent feed. For writes check the same owner and revision inside the transaction. Never let cache hits, replay results, MCP or SSR bypass the check.
5. **Guard delivery.** [Werks SSE](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/server_native.go#L918-L964) commits 200 before one middleware invocation around the stream. A derived context can stop cooperative handlers. Revoke or rotate a session by cancelling the entire affected socket and requiring a new handshake. A resource-specific denial cancels only that call. The service must reauthorize each new resource before processing or enqueueing it. Werks still needs pre-commit admission and a cancellable delivery hook covering queued messages. On session-wide expiry or failed credential refresh, discard all pending output for that session and close its sockets. Require a fresh handshake. Bound revocation across instances as specified in [shared state](docs/v1.md#shared-state-and-replay).

### Credential lifecycle and security

- Prefer secure, HttpOnly, SameSite cookies for browser sessions. Rotate session IDs on login and privilege changes. Reuse Werks' current and previous cookie secrets for bounded key rotation. Consume passkey challenges once and throttle login attempts.
- For bearer access tokens, validate trusted issuer, intended audience, token purpose, expiry, validity window and scope. For signed tokens, use a maintained verifier with configured algorithms and trusted keys. Support key rotation. Keep access tokens short-lived and separate from refresh credentials.
- Persist revocation state where all instances can see it. A self-contained access token needs a live revocation check or an explicitly accepted validity window. Require atomic refresh rotation and revoke the affected grant family on confirmed replay. Never let an evictable cache be the sole record of revocation.
- Keep sensitive responses out of shared caches. Bind private cache and idempotency keys to app, tenant, subject and operation before sharing work. Record a safe request ID, action, decision and reason code without logging credentials or payloads.

## Policies, retries and error handling

Share method authorization, admission and deadlines across HTTP, SSR, MCP, native gRPC and tunneled calls. The initiating client chooses whether to retry. A lost response must never silently create a second post.

### Configure Werks primitives

Use one explicit [limits registration](docs/api.md#request-policies) per procedure. Apply the same option list to multiple procedures in Go when they share a policy. There is no route or service override hierarchy.

- **Resolve once.** Bind the proposed sealed `rpc.Descriptor` to the owning registry, name and kind. Reject foreign bindings, duplicate dimensions, nil providers and nonpositive timeouts. Match a native or bridged full method to that registration. Unbound calls cannot enter protected handlers.
- **Start the clock before queueing.** The earlier of the incoming deadline and configured timeout wins. Require a finite server budget for unary work. Bound stream startup separately, then enforce idle and credential deadlines. Preserve cancellation through downstream calls.
- **Count callers separately from capacity.** For local quotas call [`RateLimiter.Allow(key)`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/ratelimit.go#L75) with a collision-safe tuple of app, method and scope. Client uses the verified network address for anonymous operations. Tenant adds tenant ID. Subject adds tenant, issuer and subject. Agent adds verified client ID to subject. Reject missing scope data. Use [shared atomic counters](docs/v1.md#shared-state-and-replay) for fleet quotas. Debit once at the service, including calls that cross the bridge.
- **Reserve local capacity.** Share a [`ConcurrencyLimiter`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/loadshed.go#L95) across methods using one upstream. Call `Acquire(ctx)` and defer release through completion, cancellation or panic. Quota denial maps to 429, exhausted service capacity to 503.
- **Report the effective settings.** Include the redacted Wire section in the existing [project check](#configuration-and-startup). Keep breaker and retry budgets at the dependency call site. Preserve typed [Werks errors](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/error.go).

### Retries and failure isolation

- **One retry owner.** Werks query callers can opt into [`rpc.WithRetry`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/rpc/rpc.go#L196). Native gRPC, tunnel and MCP callers own their respective retry policies. Default to one attempt. Count transparent retries. The gateway, bridge, tool adapter, SSR renderer and local dispatcher never add another attempt.
- **Only replay safe operations.** Require an explicit declaration and replayable request. A query may use POST. For writes require [transactional replay](docs/v1.md#shared-state-and-replay) including a scoped key, canonical payload digest and durable result. Reject key reuse with different input.
- **Share one deadline.** Include queue time, connection setup, attempts and backoff. Use capped exponential backoff with jitter. Treat a valid `Retry-After` as a minimum wait. Stop if that wait cannot fit, the context is cancelled or the upstream retry budget is spent.
- **Isolate an unhealthy dependency.** Scope breakers and retry budgets by app and upstream. Count dependency failures separately from validation failures, permission denials and caller cancellations. Allow limited probes during recovery. Keep unrelated services available.
- **Separate reconnect from replay.** Once response bytes reach the caller, never restart the response. Resume subscriptions only from an acknowledged cursor. A lost write response leaves the outcome uncertain until the application confirms it.

### HTTP status and error contracts

These defaults apply when Wire creates a response. Preserve a valid upstream response and the Werks RPC envelope. The gRPC column describes the equivalent application outcome. Native gRPC carries its own terminal status, often with HTTP 200. Never infer success from HTTP 200 alone.

| Outcome | HTTP | gRPC | Caller guidance |
| --- | --- | --- | --- |
| Malformed request or invalid fields | 400 or 422 | `InvalidArgument` | Correct input. Preserve safe field errors. |
| Missing or invalid credentials | 401 | `Unauthenticated` | Send the applicable `WWW-Authenticate` challenge. |
| Permission denied | 403 | `PermissionDenied` | Do not retry unchanged. |
| Resource missing | 404 | `NotFound` | Check the resource identifier. |
| Revision conflict or failed `If-Match` | 409 or 412 | `Aborted` or `FailedPrecondition` | Reload and reconcile before writing. |
| Payload too large | 413 | `ResourceExhausted` | Reduce the payload. |
| Retired Werks build | 426 | `FailedPrecondition` with explicit reload metadata | [Prompt once](PROTOCOLS.md#retired-builds). Never retry the operation automatically. |
| Caller quota exhausted | 429 | `ResourceExhausted` | Respect `Retry-After` when supplied. |
| Invalid upstream response | 502 | `Unavailable` | Consider a retry only for a transient, replay-safe failure. |
| Overload, maintenance or open breaker | 503 | `Unavailable` | Supply a meaningful retry delay when known. |
| Upstream deadline exceeded | 504 | `DeadlineExceeded` | Stop when the caller's deadline has elapsed. |
| Unexpected error or panic | 500 | `Internal` | Return a safe message and request ID. Keep diagnostics private. |

- **Successful responses.** Preserve creation and redirect headers, conditional requests and range responses. Never send a body for HEAD, 204 or 304. Keep separate `Set-Cookie` headers intact. Preserve per-call results in a batch even when its outer HTTP status is 200.
- **Before headers are sent.** Classify once, validate the proposed error status and write one response. Honor known public codes and field errors. Keep wrapped causes, stack traces and provider diagnostics out of public responses. Unknown failures default to a sanitized 500.
- **After headers are sent.** Use the protocol's error event or trailers where supported. Otherwise terminate the affected stream. Never append a JSON error to a partial file or SSR page. Treat a disconnected caller as a cancellation in telemetry.
- **Observability.** Record one final outcome per call and separate attempt counts, delay, stop reason and breaker state. Correlate logs by request ID. Keep credentials, raw payloads and high-cardinality identifiers out of metric labels.

## Start with the Go 1.28 standard library

Target Go 1.28 for Wire. Prefer standard Go interfaces at package boundaries so an existing application can adopt one helper at a time. Before adding a helper, describe the missing behavior, check Werks for an existing implementation and write a test that demonstrates the gap.

### Keep the supported API small

1. Use the standard library type directly when it fits. A caller can supply `http.Handler`, `*slog.Logger` or `*sql.DB` without learning a Wire equivalent.
2. Reuse a Werks contract such as `auth.SessionStore[U]` when it already expresses the behavior. Keep one-line conveniences private unless they remove a recurring integration problem.
3. Where providers vary, define the smallest interface the consumer needs. Keep optional capabilities separate. Prefer a function parameter for a single callback such as a health check.
4. Keep driver imports and resource ownership at startup. Isolate engine-specific writes and migrations in the application repository. Keep shared types and Wasm free of drivers.

| Use directly | Where Wire can help |
| --- | --- |
| `http.Handler`, `http.ServeMux`, `httputil.ReverseProxy` | Validate host mappings, select healthy upstreams and isolate capacity per app. |
| `http.Server`, `context`, `os/signal` | Track upgraded sockets and drain logical RPC streams that ordinary HTTP shutdown cannot see. |
| `crypto/tls`, `http.Transport` | Configure backend trust and reuse transports across requests. Delegate public certificates to the TLS ingress. |
| `database/sql`, `io/fs`, `os` | Provide typed records, revision checks and explicit durability guarantees for each backend. |
| `sync`, `time`, `container/list` | Combine expiry, eviction and duplicate-load suppression in a bounded cache. |
| `log/slog`, `runtime/metrics`, `net/http/httptest`, `testing/synctest` | Supply redacted request fields, per-method counters and deterministic tests for expiry, cancellation and draining. |

### When to add a dependency

Use Go and Werks first. For a remaining gap, **build it ourselves by default**. If implementing, testing or maintaining it correctly would be too complex, choose a maintained dependency. Consider security, interoperability and ongoing updates as part of that cost.

- **Build in Wire** when the behavior is small and easy to verify, such as composing health checks, validating configuration or applying per-app limits.
- **Use a dependency** when the work requires specialist protocol or security expertise, such as a SQL driver, a QUIC stack or an OpenID Connect verifier. Reuse established cryptographic implementations.
- **Keep the dependency contained.** Choose the smallest suitable package, review its license and transitive dependencies, pin the selected version in the consuming module and record the reason for adding it. Keep third-party types behind the provider interface so applications can switch implementations.

### Go 1.28 features to try

The [Go 1.28 draft release notes](https://go.dev/doc/go1.28) describe these features. Verify them against the release toolchain before promising support.

- **HTTP/2 WebSockets.** Prefer RFC 8441 and test `http.HTTP2Config.EnableConnectProtocol` with RFC 8441 Extended CONNECT. Adapt a request stream to the WebSocket framing layer. The existing Werks handshake hijacks an HTTP/1.1 connection, so keep that path available.
- **Input limits.** Set `http.Server.QueryLimits`, `PostFormLimits` and `MultipartFormLimits` for parsed input. Apply separate limits to raw bodies, RPC messages and tunnel queues.
- **Connection pooling.** Exercise the unified HTTP/1 and HTTP/2 pool in `http.Transport` before adding pooling code. Limit active RPCs separately because many calls can share a connection.
- **Counters.** Benchmark `sync.Counter` for frequently updated statistics such as cache hits and bytes sent. Use synchronized admission checks for hard capacity limits.

Keep QUIC, WebRTC media and database drivers behind optional integrations. Reuse Werks for gRPC over WebSockets. A program that only needs an HTTP handler and an in-memory cache should have no reason to include a media stack or database driver.

## Share Go types directly

An application defines its public messages once in a portable Go package. The Wasm client, native client and server import that package. Werks can store the values in reactive state and Widgets can render them directly.

```go
package shared

// PlayerPosition describes one player's location in the world.
type PlayerPosition struct {
	PlayerID uint64
	X, Y, Z  float32
}
```

- Define the method name, streaming mode and typed codecs beside the messages so callers and handlers agree on the contract.
- Keep the Go-to-Go path usable without mandatory code generation. Use protobuf-compatible encoding when calling a conventional gRPC service. Sharing source types still requires encoding bytes on the network.
- Let the separate gateway forward opaque connections without compiling every hosted application's types into its binary. The in-app server can import the shared package directly.
- Test a previously downloaded Wasm client against a newer server. Compiling both ends together catches different problems than upgrading them separately.

## Give applications two storage APIs

Use the same application-owned Go type in both APIs. A saved player checkpoint must survive a server restart. Its cached copy can disappear at any time. The application decides when a live position becomes a checkpoint.

### Persistent records

Use a typed reader over Werks `db.Queryer`. Expose `Read(ctx, key)` and `List(ctx, after, limit)`. Order by a stable tuple such as creation time and unique ID. Issue an opaque, authenticated cursor bound to tenant, access scope, query, sort, last tuple, version and expiry. Verify it against the current principal and filter SQL by the authorized tenant on every page. Reject tampering, expiry and scope changes before reading. Cap page size.

### Swappable SQL providers

Target **MySQL, PostgreSQL and SQLite** with the same record semantics. The application selects a driver, opens a `*sql.DB` and owns its lifetime. Go's `database/sql` manages connections and transactions. Drivers are separate dependencies, so only the selected provider needs to bring one in.

Use [Werks' existing SQL helpers](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/db/db.go) for typed queries and transactions. Its `db.Queryer` already accepts `*sql.DB`, `*sql.Tx` and `*sql.Conn`. Keep SQL execution on that interface. When an application only needs ordinary SQL, it can stop there.

A feed repository accepts a `db.Queryer` so the same queries run on a pool or within a transaction. `store.Reader[shared.Post]` expresses the public read operations. The application owns transactional writes and stale-write checks.

| Provider | Details confined to the adapter |
| --- | --- |
| MySQL | Parameter markers, duplicate-key errors and affected-row semantics |
| PostgreSQL | Numbered parameters, `RETURNING` and SQLSTATE errors |
| SQLite | File configuration, writer contention and busy handling |

The proposed [`fw migrate` workflow](docs/v1.md#migrations) plans and applies reviewed dialect-specific migrations. Engine changes may require data conversion and new SQL writes. Avoid automatic SQL translation.

### Live events and jobs

Use `db.InTx` for the post, replay result, ordered outbox event and durable job. [Every instance follows the event log](docs/v1.md#events-and-jobs) for live delivery and invalidation. Workers compete for job leases. Keep stored versions independent of transport encodings. See [provider signatures](docs/api.md#events-and-jobs) and [test fixtures](docs/api.md#test-support).

### Cache storage

Proposed calls on a server-side `cache.Cache[shared.PlayerPosition]` with the same scope. Start with a process-local memory backend.

| Call | Contract |
| --- | --- |
| `Lookup(ctx, key)` | Return a value, a hit flag and an error. An expired entry is a miss. A stored zero value is a hit. |
| Backend only | Publish with a positive lifetime and an atomic generation comparison. Keep the backend private so callers cannot bypass invalidation. |
| `Invalidate(ctx, key)` | Remove the entry and prevent an older in-flight load from repopulating it. Safe to repeat. |
| `Load(ctx, key, ttl, fetch)` | On a miss, share one fetch among concurrent callers for that scoped key. Let each caller cancel independently. Never cache a failed fetch. |

**Read path.** Bound entries, bytes, pending loads and metadata. Use a fixed array of shard epochs. A miss captures a backend incarnation and shard epoch. Include both in the in-flight key. Invalidation removes the entry and advances that shard atomically, even for absent keys. Publish only on an atomic match. Rotate the incarnation on reset or counter exhaustion. A collision may discard a valid fill. No per-key tombstones accumulate.

**Write path.** Commit first. Evict locally and deliver invalidations to every instance from the transactional outbox. A missed wake-up triggers cursor catch-up. Flush affected entries and abandon prior fills before rebuilding after a history gap. While behind or disconnected, bypass the cache. Use short TTLs for stale-tolerant reads. Use the authoritative store for immediate read-after-write and permission checks. An invalidation failure cannot roll back a committed post.

**Browser boundary.** Werks already supplies IndexedDB and browser Cache Storage. Keep server storage behind authorized application methods. Share the Go record type with the browser and keep database credentials and server cache keys private.

## Make gRPC over WebSockets the first working demo

Imagine opening a dashboard that loads a snapshot, subscribes to two live feeds and sends commands. All four calls can share one secure WebSocket. Closing one panel should cancel just its subscription.

Werks already supplies `rpc/grpcws`, the `grpc-ws.v1` subprotocol and an HTTP/2 upstream bridge. Reuse them for two deployment options.

1. **Reference deployment.** The browser reaches the Werks bridge inside the app through the ingress. The bridge dials the gRPC service over HTTP/2. The ingress routes native gRPC directly to that service, bypassing the bridge. The service authenticates both paths and owns the final method and resource checks. See [hop requirements](PROTOCOLS.md#reference-deployment).
2. **The application handles typed calls directly.** The gateway forwards the opaque connection to a Werks app. The app owns typed handlers, per-call permissions and stream limits.

| Call pattern | Example | What to demonstrate |
| --- | --- | --- |
| Unary | Load a snapshot | Both clients decode the same result and status. |
| Server streaming | Subscribe to a live feed | Cancelling one subscription leaves the other active. |
| Client streaming | Upload a batch of readings | The server returns a summary after the client finishes sending. |
| Bidirectional streaming | Exchange commands and updates | The server responds while the client is still sending. |

## Choose transports by capability

| Transport | Idea |
| --- | --- |
| HTTP/1.1 | Serve ordinary requests and provide Upgrade as a fallback for browser WebSockets. |
| HTTP/2 | Prefer Extended CONNECT for WebSockets. Multiplex page requests and serve native gRPC with deadlines, cancellation and trailers. |
| HTTP/3 | Later, the public ingress can terminate QUIC and serve pages or assets. Retain HTTP/2 and HTTP/1.1 fallback. |
| WebSockets | Support ordinary application sockets alongside the dedicated gRPC tunnel. Keep their routes and subprotocols distinct. |
| HTTP RPC and SSE | Offer explicit alternatives for unary calls and server subscriptions when WebSockets are unavailable. |
| gRPC-Web | Later, test compatibility with external clients. |
| WebRTC | Later, test authenticated signaling and a two-peer data channel. |

Let each method declare which transports preserve its behavior. Select a compatible one before sending. If a connection drops after a write, report the uncertain outcome and avoid automatic replay. Resume subscriptions only when the application supplies a cursor or acknowledgement.

For WebRTC, exchange offers, answers and ICE candidates over the existing tunnel. Use STUN for address discovery and short-lived TURN credentials when peers need a relay. Decide separately whether Wire should operate relays or group media infrastructure.

## Keep one busy client from slowing down everyone

- Limit ordinary requests, sockets, active calls and queued bytes separately. Werks' current per-stream defaults could allow 512 MiB of queued input on one fully loaded socket. Measure actual memory while a slow reader shares a connection with a fast reader.
- Authenticate the socket and authorize each method. Verify that the backend receives trusted identity information and that diagnostic logs omit credentials and payloads.
- Preserve gRPC errors, including failures sent only in trailers. Add a regression case for HTTP 200 with missing `grpc-status`, which the current Werks bridge can interpret as success.
- On shutdown, stop accepting calls, drain active streams for a bounded interval and explicitly close upgraded sockets.

## Structured logs, retention, health and status

An operator should be able to tell which app is affected, when its state changed and which requests failed. Start with Go's `log/slog` and the [Werks HTTP options](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/server_native.go). Keep the same option names where the behavior matches.

### Proposed server configuration

```go
logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
handler := a.Handler(
	app.WithLogger(logger),
	app.WithHealthChecks("/healthz", "/readyz"),
	app.WithRequiredCheck("database", db.PingContext),
	app.WithOptionalCheck("cache", checkCache),
)
```

Here `db` is the app's existing `*sql.DB`. The two dependency check options are proposed additions to Werks. Each check accepts `func(context.Context) error`. A failed database check takes this app out of rotation. A failed cache check reports degraded service while reads continue through the database.

### Logs and retention

- **Use standard handlers.** Accept a per-app `*slog.Logger`. Support text for local development, JSON for collectors and any compatible `slog.Handler`. Use `slog.LevelVar` for runtime level changes. Audit temporary debug overrides and expire them automatically.
- **Correlate events.** Carry the [Werks request ID](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/telemetry.go) through HTTP, SSR and RPC. Follow [trace propagation](PROTOCOLS.md#trace-propagation) per logical call. Record latency, attempt count, admission outcome, queue pressure and final status by bounded app, route and operation labels.
- **Redact before writing.** Exclude credentials, cookies, raw URLs, payloads and sensitive error details from every destination. Treat [browser telemetry](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/fwlog/fwlog.go) as untrusted input. Keep access logs, diagnostics and security audit events distinguishable and separately permissioned.
- **Retention.** Write structured records to stdout. The collector owns rotation, compression, storage limits and retention by category. Wire does not manage log files.
- **Handle pressure explicitly.** Bound diagnostic queues, count dropped events and expose write failures. Keep audit retention independent of diagnostic cleanup. If an operation requires durable auditing, require an acknowledgement from the audit provider before reporting success. Flush within a shutdown deadline.

### Health probes and operator status

The [Werks handler](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/server_handler_native.go#L127-L140) returns fixed success on configured probe paths. Werks owns the app endpoints. The [proposed hooks](docs/api.md#health-and-logging) add dependency checks and drain state.

| Surface | Audience | Contract |
| --- | --- | --- |
| `GET /healthz` | Process supervisor | Return 200 with `{"status":"ok"}` while the process can respond. Keep external dependencies out of liveness. |
| `GET /readyz` | Load balancer | Return 200 with `{"status":"ready"}` when the addressed app can serve traffic. Return 503 during startup, draining or a failed or stale required check. |
| `w.Status()` | Embedded Go application | Return a typed snapshot of the latest observations without running checks or exposing mutable state. |
| Proposed `fw status --json` and v1 Widgets dashboard | Authorized operators | Read the same protected snapshot. Show per-app build, checks, configured limits, active streams, queue pressure and dropped logs. |

Keep probe responses minimal and set `Cache-Control: no-store`. Schedule bounded, non-overlapping checks and expire stale results. The separate gateway reports its own liveness. It is ready with valid routes, open admission and at least one healthy target across all hosts. A host with no ready target returns 503. Other hosts remain available. Report partial failure as degraded with per-host capacity, rejections and check age in protected status. Draining or losing all targets makes gateway readiness 503.

## Lightweight deployment defaults

### Configuration and startup

- Extend the existing [`fw check`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/cmd/fw/main.go#L626-L633) aggregate report with an optional Wire section for configured projects. Share its validator with the proposed `fw serve`. Resolve defaults, JSON and explicit flags in order. Reject unknown fields, duplicates, trailing JSON, conflicting routes and invalid durations. Report field paths without secrets.
- Resolve secrets through named environment or file references. Keep secret values out of command arguments and configuration dumps. A missing required secret prevents startup.
- Preserve existing checks, exit conventions and JSON envelope. The Wire validator opens no listeners, starts no workers and applies no migrations. Report configuration sources and redacted limits from the generated registration manifest. Flag dynamic settings that require startup validation. `fw serve`, `fw status` and `fw migrate` are [proposed additions](docs/v1.md#c-generate-and-run-a-two-instance-feed).
- Start with configuration applied at startup. If reload is added, validate a complete replacement before switching. Keep the last valid configuration on failure and let active calls finish under their original policy.

### Requests at the proxy boundary

| Concern | Proposed default |
| --- | --- |
| Host routing | Match the configured hostname after handling case, ports and bracketed IPv6 consistently. Reject ambiguous mappings at startup. Unknown hosts never fall through to another tenant. |
| Client address and scheme | Default to the direct peer. [Werks proxy trust](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/traffic_ratelimit_native.go#L20-L28) currently covers rate-limit keys. Require a shared request resolver for logs, RPC addresses, rate limits and origin checks. Follow the [trust boundary](PROTOCOLS.md#reference-deployment). |
| Browser origins | Default to same-origin access. For opted-in routes, handle CORS preflight against explicit origins, methods and headers. Set `Vary: Origin` for origin-dependent responses. Keep CSRF checks and WebSocket Origin validation independent. |
| Timeouts | Bound header reads, connection setup and upstream response headers. Use operation deadlines for ordinary calls and idle or progress limits for long-lived streams. A fixed whole-response timeout would interrupt healthy subscriptions. |
| Middleware | Preserve flushing, trailers, upgrades and cancellation through logging and policy wrappers. Support `http.ResponseController` via `Unwrap` and test SSE, gRPC and WebSockets through the full chain. |
| Failure cleanup | Release admission slots and request-owned resources on success, error, panic and disconnect. Recover unexpected handler panics at the request boundary. Preserve Go's `http.ErrAbortHandler` behavior and never write a second response. |

### Rolling updates and shutdown

- Respect [Werks build-version handling](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/app/rolling_deploy_native.go). Pass through `X-FW-Build`, `X-FW-Reload-Max`, `Retry-After`, the 426 body and `Cache-Control: no-store`. A retired browser build needs a reload even when the response carries a retry delay. Keep previous hashed assets reachable during the configured grace period.
- Follow the [compression plan](PROTOCOLS.md#compression). Serve precompressed assets through Werks, opt buffered routes into gzip and keep progressive responses unbuffered. Preserve upstream encodings and validators. Negotiate gRPC compression per call.
- In embedded mode the host owns listeners and injected resources. The current `app.ListenAndServeContext` only coordinates HTTP shutdown. The [proposed lifecycle hook](docs/api.md#server-lifecycle) must mark readiness false, keep serving through the configured ingress withdrawal delay and then close admission before listener shutdown, then join `w.Shutdown(ctx)` and HTTP drain under one fresh bounded context. Hosts using `app.NewServer` can sequence these phases explicitly.
- After withdrawal, stop admitting new calls, drain active work to the deadline, cancel stragglers and flush owned log sinks. Keep profiling and detailed management routes disabled on the public listener by default.

## Hosting and operations ideas

- **Multi-app hosting** — Route by hostname, check readiness and isolate failures. Run the Werks counter and live feed side by side, then restart one while the other stays available.
- **Production hosting** — Delegate public TLS certificates to the ingress. Preserve compression and caching for versioned Wasm assets. Keep streaming responses flowing without buffering.
- **Deployment** — Use externally managed processes. Rehearse mixed-version rolling upgrades and rollback with an already-loaded Wasm tab.
- **Widgets dashboard (v1)** — Show active calls, queue sizes, cancellations, latency and errors by app and method. Restrict subscriptions to authorized operators.

## First experiments

### Configuration, proxying and lifecycle

- [ ] Compare the proposed Wire check section and startup validator on the same generated feed configuration. Reject a misspelled limit, duplicate key and missing secret without leaking values or starting a listener.
- [ ] Compare direct requests with requests through a trusted proxy. Check address attribution, credentialed preflight, unknown hosts and isolation of management endpoints.
- [ ] Fetch a compressed Wasm asset and exercise the previous-build grace period. Verify a retired build gets the original 426 response exactly once.
- [ ] Shut down during an SSE feed and two tunnel calls. Verify readiness changes first, shutdown finishes on time, and an injected database remains usable by its owner.

### Logs and health

- [ ] Fail a required database check, an optional cache check and a hanging check in turn. Verify liveness, readiness, stale results, recovery and isolation across two hosted apps.
- [ ] Capture stdout through a test collector. Verify redaction, delivery failure reporting and independent audit retention without Wire opening log files.
- [ ] Trace two calls on one socket through a slow log destination. Check correlation, redaction, drop counters, bounded shutdown and access controls on operator status.

### Werks compatibility and request policies

- [ ] Trace entry and exit order for two wrappers, an empty chain and a short circuit. Exercise a public route, a signed-in read and an editor-only PUT. Check the matched ID, one handler invocation and cleanup after cancellation or panic.
- [ ] Compile the feed example with and without admission. Verify unchanged shared types and Wasm calls. Test that omitting or mismatching the typed service guard fails the protected operation.
- [ ] Check exported Wire functions, methods and provider interfaces against the applicable [Werks naming rules](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.10.0/docs/api-naming.md). Compile the usage examples as tests once the APIs exist.
- [ ] Run a replay-safe read against a failing backend with retries enabled in Werks. Count upstream attempts and verify Wire does not multiply them. Test a lost mutation response separately and require one committed write.
- [ ] Use a fake clock to cover both forms of `Retry-After`, cancellation during backoff, exhausted budgets and breaker recovery while a second upstream remains healthy.
- [ ] Run the same error cases through interchangeable classifiers and response mappers. Check HTTP status, headers, field errors, gRPC trailers, mixed batch results and redaction before and after the first response byte.

### Identity and permissions

- [ ] Compile a Werks reference app with two interchangeable identity and policy providers. Run the same behavior tests with each provider and keep handlers and shared types unchanged.
- [ ] Attempt the same protected edit through HTTP RPC, SSR dispatch where permitted, native gRPC and the WebSocket bridge. Verify the owner succeeds, another tenant is denied and provider outages never execute the edit. Verify SSR GET still refuses mutations.
- [ ] Revoke a session on instance A while instance B is streaming. Verify denial of new calls and cancellation of existing subscriptions within the promised window.
- [ ] Race two refreshes, test expired and wrong-audience tokens, rotate keys and verify redaction across logs, traces and SSR output.
- [ ] Send identical idempotency keys from different users concurrently. Verify neither receives the other's result, including while the first request is still running.

### Storage and caching

- [ ] Run one contract suite against MySQL, PostgreSQL and SQLite using the same typed handler. Check missing records, duplicate creates, stale revisions, rollback, tenant isolation and cancellation. Verify the core and Wasm builds import no database driver.
- [ ] Save a checkpoint, restart with an empty cache and read it back. Race two updates against one revision and require exactly one winner.
- [ ] Use `testing/synctest` to verify expiry without sleeps. Test a zero-value hit, eviction, a cancelled waiter and invalidation during a slow fetch.
- [ ] Use the same key in two tenants. Verify isolation in the store, the cache and concurrent fetches.

### Transport compatibility

- [ ] Compare a browser call over WSS with a native HTTP/2 call to the same independent gRPC backend.
- [ ] Exercise the same tunnel over HTTP/1.1 Upgrade and Go 1.28 HTTP/2 Extended CONNECT. Verify cancellation leaves unrelated streams open.
- [ ] Exercise all four call patterns and compare messages, metadata, deadlines and final status.
- [ ] Cancel one of two subscriptions, stall a reader and restart the backend. Check that resources are released and unrelated calls keep working where possible.
- [ ] Block WebSocket upgrades. Verify that an explicitly supported HTTP read succeeds and an interrupted write is never silently duplicated.
- [ ] Later, compare the same `PlayerPosition` type over a WebRTC data channel and a WebSocket.
