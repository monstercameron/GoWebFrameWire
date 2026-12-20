# GoWebFrameWire ideas

**First priority** — Let a Go WebAssembly client and a native Go client call the same service using the same Go types. The browser uses gRPC tunneled through WebSockets. The native client uses gRPC over HTTP/2.

This is a working list of proposals. The [project plan](README.md) tracks milestones and the [protocol analysis](PROTOCOLS.md) covers implementation details and current Werks capabilities.

## Make Wire feel like Werks

**Design test.** Take a working Werks example and add Wire in the server entry point. Keep the shared package, Wasm client, procedure declarations and typed handlers unchanged. A developer who knows Werks should be able to predict the next call.

### The same feed with and without Wire

These fragments use Werks' [shared feed procedures](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/examples/06-fullstack-rpc-ssr/shared/rpc.go) and [server registration pattern](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/examples/06-fullstack-rpc-ssr/server/main.go). Assume the application supplies the handlers, assets, providers and policy. The `wire` names are proposals.

**Werks today**

```go
a := ui.NewApp()
rpc.Handle(a, shared.LoadFeed, loadFeed)
rpc.HandleStream(a, shared.LiveEvents, liveEvents)

handler := a.Handler(app.WithAssets(files))
return app.ListenAndServeContext(ctx, addr, handler)
```

**With Wire handling access and request policy**

```go
a := ui.NewApp()
w, err := wire.New(
	wire.WithAuthenticator(authenticator),
	wire.WithAuthorizer(permissions),
	wire.WithPolicy(shared.LoadFeed, feedPolicy),
	wire.WithLogger(logger),
)
if err != nil {
	return err
}

rpc.WithMiddleware(a, w.RPCMiddleware())
rpc.Handle(a, shared.LoadFeed, loadFeed)
rpc.HandleStream(a, shared.LiveEvents, liveEvents)

handler := a.Handler(app.WithAssets(files))
return app.ListenAndServeContext(ctx, addr, w.Handler(handler))
```

`w.Handler` wraps an ordinary `http.Handler` and establishes request identity. `w.RPCMiddleware()` checks each operation, including in-process SSR dispatch. Use the shared procedure value in `WithPolicy` so the server never repeats the string `"posts.feed"`. For a Werks app terminating its own gRPC tunnel, the matching registration is `srv.Use(w.GRPCInterceptor())`.

### API conventions

Follow the [Werks API naming guide](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/docs/api-naming.md) across every Wire package, including exported provider interfaces.

| When a developer wants to… | Proposed spelling | Convention |
| --- | --- | --- |
| Create an instance | `wire.New(opts ...Option) (*Server, error)` | Use `New` for the primary object and `With…` for options. Validate incompatible settings at construction. |
| Configure a procedure | `wire.WithPolicy(shared.LoadFeed, feedPolicy)` | Accept the existing typed procedure. Keep policy registration local to the server instance. |
| Read the verified identity | `principal, ok := identity.From(ctx)` | Follow `router.From(ctx)` for context lookups. Handle an absent identity explicitly. |
| Use typed storage | `store.Collection[shared.Post]` | Accept a scoped collection from a provider. Put the application type on the collection once. |
| Load a cached value | `posts.Load(ctx, key, ttl, fetch)` | Put context first, then values, then the callback, then any variadic `opts`. |
| Return a public error | `rpc.Error(http.StatusConflict, code, message)` | Preserve the Werks error type and its field errors. |

Use one spelling per operation. Keep `rpc.Query`, `rpc.Action`, `rpc.Stream`, `rpc.Handle` and `rpc.HandleStream` as the application vocabulary. Expose adapters where Werks already accepts a handler, middleware, interceptor or store. Swapping a provider changes construction only.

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

This sketch uses a standard `http.ServeMux` and application-supplied handlers. The nested mux receives the original path. Werks' [HTTP rate limiter](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/app/traffic_ratelimit_native.go) already exposes a compatible `Wrap` method.

```go
api := http.NewServeMux()
api.Handle("GET /api/posts/{id}", readPost)
api.Handle("PUT /api/posts/{id}", wire.Chain(editPost, requireEditor))

root := http.NewServeMux()
root.Handle("/api/", wire.Chain(api, w.Handler, requireSignIn, limiter.Wrap))
root.Handle("/", a.Handler())

handler := wire.Chain(root, accessLog, recoverPanics)
```

The outer logger observes every request, including recovered failures. The API group establishes identity before checking sign-in. Only the matched PUT handler requires edit permission. The Werks app owns the remaining paths and its own RPC policy. To share Wire identity with those paths too, move `w.Handler` from the API group to the outer chain after recovery.

```go
func requireEditor(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !mayEdit(r.Context(), r.PathValue("id")) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
```

Here `mayEdit` represents a local permission check for a plain HTTP route. Use the policy error mapper for fallible providers. Put path-value checks inside the matched route. Keep request state in typed context accessors and pass a derived context with `r.WithContext(ctx)`.

### Pick the right scope

- **HTTP request** — wrap once for logging, recovery and request identity. Preserve streaming, upgrades, trailers and cancellation. Never invoke the rest of the chain twice to retry a request.
- **Werks procedure** — use `rpc.WithMiddleware` for each operation, including batched calls and SSR dispatch. Keep `rpc.StatusError` and typed field errors intact.
- **Tunnel stream** — use `grpcws.Server.Use` when the app owns the tunnel. A WebSocket upgrade runs HTTP middleware once. Authorize every stream at its terminating service or through an explicit bridge hook.

## Make Werks compatibility the standard

An application should be able to switch identity providers, policy engines, storage backends or hosting modes without changing its shared Go types or rewriting handlers. Give each server capability a small, stable interface and a common set of behavior tests. Reuse an existing Werks interface whenever it fits.

For each supported Werks release, track every server integration as **provided by Werks**, **adapted by Wire**, **provided by the application** or **missing**. The starting inventory below is based on Werks 1.9.0. Verify the inventory against the framework's exported APIs, examples and integration tests whenever Werks changes.

| Werks integration | What Wire should provide or preserve |
| --- | --- |
| `app.App.Handler`, SSR, hydration, assets and PWA | Mount a standard handler or forward to an app process. Preserve streaming, content negotiation, CSP nonces, cookies, redirects and cache headers. |
| `auth.Session[U]`, `auth.SessionState[U]`, `auth.RequireAuth` | Populate browser-safe session state from verified server identity. Enforce access independently on the server, including direct requests and SSR. |
| `auth.CookieCodec[U]`, `auth.SessionStore[U]`, passkeys and lockout | Offer a Werks session provider, durable session storage, challenge lifecycle and login throttling. Keep external identity providers interchangeable. |
| `rpc.WithMiddleware`, queries, actions, forms, uploads and SSE | Carry verified identity through HTTP and in-process SSR. Apply policy per operation, including each call in a batch. Preserve validation errors, CSRF protections and cancellation. |
| `grpcws.Server.Use`, `grpcws.NewUpstreamProxy`, native gRPC | Apply the same identity and policy rules to each logical call. Preserve deadlines, status and trailers across transports. |
| `db`, `rpc.IdempotencyStore`, application and RPC caches | Provide storage adapters with explicit isolation, expiry and failure behavior. Scope private results before any cache lookup or duplicate-call coalescing. |
| `app.Observer`, request IDs, logging, health checks and shutdown | Correlate requests and streams, redact sensitive data, expose readiness and coordinate draining. |

Keep provider configuration per application. Verify required capabilities at startup and reject incomplete protected routes. Add optional capabilities through separate interfaces so existing implementations keep compiling. A provider swap must preserve error meanings, isolation, cancellation and revocation guarantees.

## Authentication, authorization and tokens

**Authentication** establishes who is calling. **Authorization** decides whether that caller may perform a specific action on a specific resource in a tenant. An authenticated connection can carry calls with different permissions.

### Proposed provider contracts

These are method sketches for discussion. Each row is a separate capability. Use `context.Context` first, return typed errors and keep provider SDK types inside adapters.

| Capability | Proposed interface method | Possible implementations |
| --- | --- | --- |
| Authenticator | `Authenticate(ctx, credential) (Principal, error)` | Werks session cookie, verified service identity, external identity provider |
| Authorizer | `Authorize(ctx, principal, action, resource) (Decision, error)` | Ownership rules, roles, attribute policies, external policy service |
| Session store | Existing [`auth.SessionStore[U]`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/auth/session_native.go) with `Get`, `Put` and `Delete` | Werks memory store for tests, shared durable store for multiple instances |
| Token verifier | `Verify(ctx, token, requirements) (Principal, error)` | Opaque token lookup, trusted issuer's signed access token |
| Token issuer | `Issue(ctx, grant) (TokenSet, error)` | Local issuer or delegated authorization service |
| Refresh manager | `Rotate(ctx, refreshToken) (TokenSet, error)` | Atomic single-use exchange with replay detection |
| Revoker | `Revoke(ctx, grantID) error` | Durable grant registry or provider revocation endpoint |
| Audit sink | `Record(ctx, event) error` | Structured log or externally managed audit trail |

An application that only validates tokens issued elsewhere should need no signing keys. Keep the subject, issuer, verified tenant membership, granted scopes and expiry in a server-side principal. Reuse the application's shared `U` for safe user data. Keep raw credentials, refresh tokens and private claims out of browser state, SSR boot data, URLs and logs.

### One policy across transports

1. **Identify the caller.** Each route declares its accepted credential types. Reject ambiguous credentials. For Werks cookies use `CookieCodec.VerifyRequest` so an unavailable session store can be distinguished from an invalid session. Validate browser WebSocket origins and preserve Werks' CSRF checks on cookie-authenticated mutations.
2. **Resolve the operation.** Map transport-specific method names to a stable application action such as `posts.edit`. Load the target's tenant and owner from authoritative data. Check the caller's membership before accepting a requested tenant. Never take roles or ownership from a client header.
3. **Require explicit permission.** Deny by default. Only an affirmative decision with no error permits execution. Missing or invalid credentials map to HTTP 401 and gRPC `Unauthenticated`. A denied action maps to 403 and `PermissionDenied`. An unavailable required provider blocks execution and maps to 503 and `Unavailable`.
4. **Enforce at the right layer.** An HTTP handler can verify a session and a [Werks interceptor](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/server_native.go) can check a method. The application must check resource ownership when it decodes the request. The [upstream bridge](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/proxy_native.go) does not run the typed server's interceptors. Require an enforcing upstream or a dedicated bridge hook. Strip untrusted identity metadata and establish trusted backend identity explicitly.
5. **Protect long-lived calls.** Recheck authorization when a stream changes resource or operation. Stop protected delivery at credential expiry. Define a maximum revocation delay and cancel affected subscriptions on logout or permission loss. Apply the same checks to SSE and WebRTC room signaling.

### Credential lifecycle and security

- Prefer secure, HttpOnly, SameSite cookies for browser sessions. Rotate session IDs on login and privilege changes. Reuse Werks' current and previous cookie secrets for bounded key rotation. Consume passkey challenges once and throttle login attempts.
- For bearer access tokens, validate trusted issuer, intended audience, token purpose, expiry, validity window and scope. For signed tokens, use a maintained verifier with configured algorithms and trusted keys. Support key rotation. Keep access tokens short-lived and separate from refresh credentials.
- Persist revocation state where all instances can see it. A self-contained access token needs a live revocation check or an explicitly accepted validity window. Require atomic refresh rotation and revoke the affected grant family on confirmed replay. Never let an evictable cache be the sole record of revocation.
- Keep sensitive responses out of shared caches. Bind private cache and idempotency keys to app, tenant, subject and operation before sharing work. Record a safe request ID, action, decision and reason code without logging credentials or payloads.

## Policies, retries and error handling

Give each operation one effective policy across HTTP, SSR, native gRPC and tunneled calls. For example, a feed read may tolerate a short retry after an upstream outage. Posting to that feed must never silently create a second post if the first response gets lost.

### Policy providers

| Proposed capability | Decision | Existing behavior to reuse |
| --- | --- | --- |
| Policy resolver | Resolve app defaults, route or service rules and method overrides into one immutable policy per call. | Werks procedure names, kinds and gRPC full methods |
| Admission controller | Admit, queue within a deadline or reject. Apply caller quotas separately from upstream capacity. | Werks [rate limits](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/ratelimit.go) and [concurrency limits](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/loadshed.go) |
| Retry policy | Given the operation, failure, attempt count, replay safety and remaining time, return a delay or a reason to stop. | [Retry budgets, circuit breakers and Retry-After parsing](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/resilience.go) |
| Error classifier | Convert a wrapped Go error into a stable code, safe message, field errors and failure category. | `errors.Is`, `errors.As`, `fwerr.CodeOf` and [`rpc.StatusError`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/error.go) |
| Response mapper | Select the HTTP status, allowed headers or terminal stream status for a classified outcome. | [Werks gRPC status helpers](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/grpcws/wire.go), `HTTPStatus()` and `FieldErrors()` |

Validate policies at startup. More specific rules may tighten hard limits but cannot bypass required authentication, tenant isolation, replay restrictions or the caller's deadline. Reject ambiguous overrides. Expose the effective policy and its source through `wire check` with sensitive settings redacted.

### Retries and failure isolation

- **One retry owner.** Werks queries can already opt into [`rpc.WithRetry`](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/rpc/rpc.go). Default Wire to one attempt. Enable additional attempts at one layer only. Count the original call in the maximum and account for any transparent transport retries.
- **Only replay safe operations.** Require an explicit replay-safe declaration and a replayable request body. A query may use POST. For a mutation, require an application guarantee that the same scoped idempotency key and payload cannot commit twice, even across restarts. Reject a reused key with a different payload.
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
| Werks client build expired | 426 | HTTP-specific | Preserve the update prompt response. Do not replay the request. |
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
4. Keep driver imports, provider configuration and resource ownership at startup. A provider change should leave handlers, shared types and the Wasm build untouched.

| Use directly | Where Wire can help |
| --- | --- |
| `http.Handler`, `http.ServeMux`, `httputil.ReverseProxy` | Validate host mappings, select healthy upstreams and isolate capacity per app. |
| `http.Server`, `context`, `os/signal` | Track upgraded sockets and drain logical RPC streams that ordinary HTTP shutdown cannot see. |
| `crypto/tls`, `http.Transport` | Configure backend trust and reuse transports across requests. Keep certificate automation optional. |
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

- **HTTP/2 WebSockets.** Test `http.HTTP2Config.EnableConnectProtocol` with RFC 8441 Extended CONNECT. Adapt a request stream to the WebSocket framing layer. The existing Werks handshake hijacks an HTTP/1.1 connection, so keep that path available.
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
- Let a standalone Wire server forward messages without compiling every hosted application's types into its binary. An embedded handler can import the shared package directly.
- Test a previously downloaded Wasm client against a newer server. Compiling both ends together catches different problems than upgrading them separately.

## Give applications two storage APIs

Use the same application-owned Go type in both APIs. A saved player checkpoint must survive a server restart. Its cached copy can disappear at any time. The application decides when a live position becomes a checkpoint.

### Persistent records

Proposed calls on a server-side `store.Collection[shared.PlayerPosition]` scoped to an app, tenant and collection.

| Call | Contract |
| --- | --- |
| `Read(ctx, key)` | Return the value, its revision and an error. Distinguish an absent key from a failed read. |
| `Create(ctx, key, value)` | Insert only if absent and return the committed revision. |
| `Replace(ctx, key, revision, value)` | Atomically compare the revision and write. Return a conflict on a stale revision. |
| `Delete(ctx, key, revision)` | Delete only the version the caller read. A later recreation must have a fresh revision. |

- Explore a standard-library file backend for small, single-process deployments. Document crash recovery, file synchronization and replacement guarantees on Windows and Linux before advertising durable writes. Never silently downgrade persistent storage to memory.
- Keep keys scoped using trusted application and tenant identity. Version stored records independently of RPC encodings so a network change does not force a database migration.

### Swappable SQL providers

Target **MySQL, PostgreSQL and SQLite** with the same record semantics. The application selects a driver, opens a `*sql.DB` and owns its lifetime. Go's `database/sql` manages connections and transactions. Drivers are separate dependencies, so only the selected provider needs to bring one in.

Use [Werks' existing SQL helpers](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/db/db.go) for typed queries and transactions. Its `db.Queryer` already accepts `*sql.DB`, `*sql.Tx` and `*sql.Conn`. Keep SQL execution on that interface. When an application only needs ordinary SQL, it can stop there.

For portable records, let each provider implement the same storage operations. A handler that only reads checkpoints can declare this local interface against the proposed collection API.

```go
type checkpointReader interface {
	Read(ctx context.Context, key string) (shared.PlayerPosition, store.Revision, error)
}
```

The handler receives a collection already scoped to the app and tenant. It sees the same Go value, opaque revision and error contract with every provider. Only the provider needs to know how its database performs an atomic revision check.

| Provider | Details confined to the adapter |
| --- | --- |
| MySQL | Parameter markers, duplicate-key errors and affected-row semantics |
| PostgreSQL | Numbered parameters, `RETURNING` and SQLSTATE errors |
| SQLite | File configuration, writer contention and busy handling |

Switching engines can require schema and data migration. Keep that work explicit. Avoid a universal query builder or SQL rewriting layer. Expose provider-specific features through the application's driver when portability is unnecessary.

### Cache storage

Proposed calls on a server-side `cache.Cache[shared.PlayerPosition]` with the same scope. Start with a process-local memory backend.

| Call | Contract |
| --- | --- |
| `Lookup(ctx, key)` | Return a value, a hit flag and an error. An expired entry is a miss. A stored zero value is a hit. |
| `Put(ctx, key, value, ttl)` | Set a positive lifetime. Enforce entry and encoded-byte budgets and evict least recently used entries when full. |
| `Invalidate(ctx, key)` | Remove the entry and prevent an older in-flight load from repopulating it. Safe to repeat. |
| `Load(ctx, key, ttl, fetch)` | On a miss, share one fetch among concurrent callers for that scoped key. Let each caller cancel independently. Never cache a failed fetch. |

**Read path.** On a miss, load the durable record. If the cache fails, allow a direct store read within the app's concurrency budget. Applications requiring the latest committed revision can bypass the cache.

**Write path.** Commit to the store first, then invalidate the cached copy. Surface invalidation failures separately so callers know the write already committed. Process-local invalidation only reaches one instance. Use short lifetimes for stale-tolerant reads and plan cross-instance invalidation before promising stronger consistency.

**Browser boundary.** Werks already supplies IndexedDB and browser Cache Storage. Keep server storage behind authorized application methods. Share the Go record type with the browser and keep database credentials and server cache keys private.

## Make gRPC over WebSockets the first working demo

Imagine opening a dashboard that loads a snapshot, subscribes to two live feeds and sends commands. All four calls can share one secure WebSocket. Closing one panel should cancel just its subscription.

Werks already supplies `rpc/grpcws`, the `grpc-ws.v1` subprotocol and an HTTP/2 upstream bridge. Reuse them for two deployment options.

1. **Wire terminates the tunnel.** Each logical call becomes an HTTP/2 request to a configured gRPC service. Native clients reach that same service through Wire over HTTP/2. Try this first.
2. **The application terminates the tunnel.** Wire forwards the WebSocket upgrade to a Werks app. The app owns typed handlers, per-call permissions and stream limits.

| Call pattern | Example | What to demonstrate |
| --- | --- | --- |
| Unary | Load a snapshot | Both clients decode the same result and status. |
| Server streaming | Subscribe to a live feed | Cancelling one subscription leaves the other active. |
| Client streaming | Upload a batch of readings | The server returns a summary after the client finishes sending. |
| Bidirectional streaming | Exchange commands and updates | The server responds while the client is still sending. |

## Choose transports by capability

| Transport | Idea |
| --- | --- |
| HTTP/1.1 | Serve ordinary requests and keep the Upgrade path available for browser WebSockets. |
| HTTP/2 | Multiplex page requests and support native gRPC with deadlines, cancellation and trailers. |
| HTTP/3 | Add a QUIC listener for pages, assets and compatible HTTP requests. Test fallback when UDP is blocked. |
| WebSockets | Support ordinary application sockets alongside the dedicated gRPC tunnel. Keep their routes and subprotocols distinct. |
| HTTP RPC and SSE | Offer explicit alternatives for unary calls and server subscriptions when WebSockets are unavailable. |
| gRPC-Web | Explore compatibility with existing browser clients that use this protocol. |
| WebRTC | Use authenticated signaling through Wire for peer data, voice and video. Try a two-peer data channel first. |

Let each method declare which transports preserve its behavior. Select a compatible one before sending. If a connection drops after a write, report the uncertain outcome and avoid automatic replay. Resume subscriptions only when the application supplies a cursor or acknowledgement.

For WebRTC, exchange offers, answers and ICE candidates over the existing tunnel. Use STUN for address discovery and short-lived TURN credentials when peers need a relay. Decide separately whether Wire should operate relays or group media infrastructure.

## Keep one busy client from slowing down everyone

- Limit ordinary requests, sockets, active calls and queued bytes separately. Werks' current per-stream defaults could allow 512 MiB of queued input on one fully loaded socket. Measure actual memory while a slow reader shares a connection with a fast reader.
- Authenticate the socket and authorize each method. Verify that the backend receives trusted identity information and that diagnostic logs omit credentials and payloads.
- Preserve gRPC errors, including failures sent only in trailers. Add a regression case for HTTP 200 with missing `grpc-status`, which the current Werks bridge can interpret as success.
- On shutdown, stop accepting calls, drain active streams for a bounded interval and explicitly close upgraded sockets.

## Structured logs, retention, health and status

An operator should be able to tell which app is affected, when its state changed and which requests failed. Start with Go's `log/slog` and the [Werks HTTP options](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/app/server_native.go). Keep the same option names where the behavior matches.

### Proposed server configuration

```go
logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
w, err := wire.New(
	wire.WithLogger(logger),
	wire.WithHealthChecks("/healthz", "/readyz"),
	wire.WithRequiredCheck("database", db.PingContext),
	wire.WithOptionalCheck("cache", checkCache),
)
if err != nil {
	return err
}
```

Here `db` is the app's existing `*sql.DB`. Each check accepts `func(context.Context) error`. A failed database check takes this app out of rotation. A failed cache check reports degraded service while reads continue through the database.

### Logs and retention

- **Use standard handlers.** Accept a per-app `*slog.Logger`. Support text for local development, JSON for collectors and any compatible `slog.Handler`. Use `slog.LevelVar` for runtime level changes. Audit temporary debug overrides and expire them automatically.
- **Correlate events.** Carry the [Werks request ID](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/app/telemetry.go) through HTTP, SSR and RPC. Give each multiplexed call its own ID alongside the connection ID. Include app, build, route pattern, operation, duration, attempt count and final HTTP or gRPC status. Record health transitions once per change.
- **Redact before writing.** Exclude credentials, cookies, raw URLs, payloads and sensitive error details from every destination. Treat [browser telemetry](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/fwlog/fwlog.go) as untrusted input. Keep access logs, diagnostics and security audit events distinguishable and separately permissioned.
- **Give retention an owner.** With stdout or an external collector, the deployment controls retention. For an optional Wire file handler, configure maximum age, segment size and total bytes per app and log category. Rotate and optionally compress closed segments. Prune only closed segments owned by that handler, including after restart. Never prune application records or other tenants' files.
- **Handle pressure explicitly.** Bound diagnostic queues, count dropped events and expose write failures. Keep audit retention independent of diagnostic cleanup. If an operation requires durable auditing, require an acknowledgement from the audit provider before reporting success. Flush within a shutdown deadline.

### Health probes and operator status

The [Werks handler](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/app/server_handler_native.go) currently returns fixed success responses on configured probe paths. Give each path one owner. When Wire owns the probes, it can report dependency failures and draining while retaining the Werks success responses.

| Surface | Audience | Contract |
| --- | --- | --- |
| `GET /healthz` | Process supervisor | Return 200 with `{"status":"ok"}` while the process can respond. Keep external dependencies out of liveness. |
| `GET /readyz` | Load balancer | Return 200 with `{"status":"ready"}` when the addressed app can serve traffic. Return 503 during startup, draining or a failed or stale required check. |
| `w.Status()` | Embedded Go application | Return a typed snapshot of the latest observations without running checks or exposing mutable state. |
| `wire status --json` and Widgets dashboard | Authorized operators | Read the same snapshot through a protected management endpoint. Scope results to authorized apps. Show state, uptime, build, last transition, check age, active streams, queue pressure, dropped logs and retention failures. |

Keep probe responses minimal and set `Cache-Control: no-store`. Run checks on a bounded schedule with deadlines, prevent overlapping checks and cancel them on shutdown. Track each app separately so a failed upstream cannot make every hosted app unready. Mark the app unready before draining its connections.

## Lightweight deployment defaults

### Configuration and startup

- Use the same validation for `wire check` and `wire serve`. Resolve defaults, then the JSON file, then explicitly supplied flags. Reject unknown fields, duplicate keys, trailing JSON, conflicting routes and invalid durations. Report the field path without echoing sensitive values.
- Resolve secrets through named environment or file references. Keep secret values out of command arguments and configuration dumps. A missing required secret prevents startup.
- Let `wire check --json` return machine-readable diagnostics without binding ports, starting workers or changing data. Send human diagnostics to stderr. Return a nonzero exit code on failure. Include the Wire build and Go toolchain in `wire version`.
- Start with configuration applied at startup. If reload is added, validate a complete replacement before switching. Keep the last valid configuration on failure and let active calls finish under their original policy.

### Requests at the proxy boundary

| Concern | Proposed default |
| --- | --- |
| Host routing | Match the configured hostname after handling case, ports and bracketed IPv6 consistently. Reject ambiguous mappings at startup. Unknown hosts never fall through to another tenant. |
| Client address and scheme | Trust the direct peer by default. Accept forwarding data only from configured `net/netip` prefixes. Walk a trusted chain from the nearest hop and stop at the first untrusted address. Rebuild outbound forwarding headers from that result. |
| Browser origins | Default to same-origin access. For opted-in routes, handle CORS preflight against explicit origins, methods and headers. Set `Vary: Origin` for origin-dependent responses. Keep CSRF checks and WebSocket Origin validation independent. |
| Timeouts | Bound header reads, connection setup and upstream response headers. Use operation deadlines for ordinary calls and idle or progress limits for long-lived streams. A fixed whole-response timeout would interrupt healthy subscriptions. |
| Middleware | Preserve flushing, trailers, upgrades and cancellation through logging and policy wrappers. Support `http.ResponseController` via `Unwrap` and test SSE, gRPC and WebSockets through the full chain. |
| Failure cleanup | Release admission slots and request-owned resources on success, error, panic and disconnect. Recover unexpected handler panics at the request boundary. Preserve Go's `http.ErrAbortHandler` behavior and never write a second response. |

### Rolling updates and shutdown

- Respect [Werks build-version handling](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/app/rolling_deploy_native.go). Pass through `X-FW-Build`, `X-FW-Reload-Max`, `Retry-After`, the 426 body and `Cache-Control: no-store`. A retired browser build needs a reload even when the response carries a retry delay. Keep previous hashed assets reachable during the configured grace period.
- Preserve the upstream representation of precompressed Wasm. Keep `Content-Type`, `Content-Encoding`, `Vary`, range responses and validators consistent. Skip compression when the upstream already encoded the body.
- In embedded mode, the host owns the listener and injected resources. Wire should expose a bounded `w.Shutdown(ctx)` for its checks, tunnels and queues. In standalone mode, Wire also shuts down the listener and providers it created. Repeated shutdown calls should be safe.
- Mark readiness false, stop admitting new calls, drain active work to the deadline, cancel stragglers and flush owned log sinks. Keep profiling and detailed management routes disabled on the public listener by default.

## Hosting and operations ideas

- **Multi-app hosting** — Route by hostname, check readiness and isolate failures. Run the Werks counter and live feed side by side, then restart one while the other stays available.
- **Production hosting** — Explore automatic TLS certificates, compression and caching for versioned Wasm assets. Keep streaming responses flowing without buffering.
- **Deployment** — Start with externally managed app processes. Explore supervision, rolling upgrades and rollback once connection draining works.
- **Widgets dashboard** — Show active calls, queue sizes, cancellations, latency and errors by app and method. Use Wire's own subscription mechanism to update the dashboard.

## First experiments

### Configuration, proxying and lifecycle

- [ ] Run the README configuration through both commands. Reject a misspelled limit, a duplicated key and a missing secret identically without leaking values or starting a listener during validation.
- [ ] Compare direct requests with requests through a trusted proxy. Check address attribution, credentialed preflight, unknown hosts and isolation of management endpoints.
- [ ] Fetch a compressed Wasm asset and exercise the previous-build grace period. Verify a retired build gets the original 426 response exactly once.
- [ ] Shut down during an SSE feed and two tunnel calls. Verify readiness changes first, shutdown finishes on time, and an injected database remains usable by its owner.

### Logs and health

- [ ] Fail a required database check, an optional cache check and a hanging check in turn. Verify liveness, readiness, stale results, recovery and isolation across two hosted apps.
- [ ] Rotate logs in a temporary directory, restart, advance the clock and enforce both age and byte limits. Verify active segments, audit records and another app's files survive diagnostic cleanup.
- [ ] Trace two calls on one socket through a slow log destination. Check correlation, redaction, drop counters, bounded shutdown and access controls on operator status.

### Werks compatibility and request policies

- [ ] Trace entry and exit order for two wrappers, an empty chain and a short circuit. Exercise a public route, a signed-in read and an editor-only PUT. Check the matched ID, one handler invocation and cleanup after cancellation or panic.
- [ ] Compile the feed example with and without Wire. Compare the change in the server entry point and verify that the shared package, Wasm client and typed handlers stay unchanged.
- [ ] Check exported Wire functions, methods and provider interfaces against the applicable [Werks naming rules](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/docs/api-naming.md). Compile the usage examples as tests once the APIs exist.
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
- [ ] Send the same `PlayerPosition` type through a WebRTC data channel and a WebSocket. Measure latency and delivery behavior before choosing a default for live movement.
