# GoWebFrameWire API proposal

Design draft. These are proposed Go declarations for discussion. The first tag includes wire.Chain. See the [development example](../wire/example_native_test.go) for implemented server calls. Each section names its package. Opaque types stand for implementation details.

## Server lifecycle

Package wire. The in-app server wraps a Werks application. Host routing stays in the gateway. A configured gRPC bridge can route registered methods to fixed HTTPS origins. Validate options before accepting traffic. The host retains ownership of listeners, database pools and loggers it provides.

```go
type Server struct {
	// private fields
}
type Option func(*config) error

func New(opts ...Option) (*Server, error)
func (s *Server) Wrap(next http.Handler) http.Handler
func WithDrainDelay(d time.Duration) Option
func (s *Server) BeginDrain(ctx context.Context) error
func (s *Server) Shutdown(ctx context.Context) error
```

BeginDrain marks readiness false immediately, then blocks for the propagation delay. Keep serving normally while the ingress withdraws this instance. Wait for the configured propagation delay within the shutdown budget, then stop new requests and OPEN calls. Zero delay suits a single process. Shutdown ensures this phase has completed, waits for admitted work and cancels stragglers. Concurrent and repeated calls share one drain. The host owns the listener, unless it uses `wire.Serve`.

`wire.Serve(ctx, s, h, wire.Listen{...})` binds HTTP/1.1, HTTP/2, h2c and optional HTTP/3 listeners, wraps `h`, keeps probes on plain HTTP and runs the drain order above. `wire.CertFiles` reloads certificates when the files change, and `wire.SelfSigned` is for tests.

Refusals while draining carry `Retry-After`, `Cache-Control: no-store` and, on HTTP/1.x, `Connection: close`. Set them with `WithRetryAfter` and `WithUnavailable`. `WithAccessLog` shapes the completion record, `WithPanicHandler` renders a page for a panic before commitment, and `DroppedLogs` counts records lost from the log queue.

Proposed in Werks app. ListenAndServeContext currently only drains HTTP. Call w.BeginDrain before HTTP shutdown, then join w.Shutdown with HTTP shutdown. Use one fresh deadline independent of the cancelled serving context. Even if withdrawal times out, stop admission and close owned sockets.

```go
func WithDrain(begin, drain func(context.Context) error) ServerOption
```

## Middleware

Package wire. Compose handlers once at startup. The first wrapper enters first and exits last. A wrapper continues by calling the next handler once, or writes a response and returns early.

```go
func Chain(next http.Handler, middleware ...func(http.Handler) http.Handler) http.Handler

func WithTunnel(cfg tunnel.Config) Option
func (s *Server) Protect(op identity.Operation, next http.Handler) (http.Handler, error)
func (s *Server) Authenticate(ctx context.Context, credential identity.Credential, audience string) (context.Context, error)
func (s *Server) Delegate(ctx context.Context, grantID string) (context.Context, error)
```

`Chain` leaves the writer unwrapped itself, so `http.ResponseController` reaches the server writer. Middleware that wraps a response writer must expose `Unwrap` to preserve controller operations. `chain_http_test.go` exercises flush and trailers over real HTTP/1.1 and negotiated HTTP/2 TLS connections, HTTP/1.1 hijacking, client disconnect cancellation, and bounded TCP backpressure. Hijacking is an HTTP/1.1 fallback; HTTP/2 does not support `http.Hijacker`.

`retry_paths_native_test.go` sends POST, GET and keyed POST requests over real HTTP connections through a composed middleware chain, the gateway reverse proxy and the default dependency policy. It verifies one upstream attempt for reset, 502, 503 with `Retry-After` and deadline failures, a sanitized application error, and a healthy route after each failure. An idempotency key is forwarded but does not itself opt an operation into replay-safe retries.

The routed `tunnel.Bridge` requires a verified principal with a stable `GrantID` and `Revision`. After the authoritative session store commits logout or rotation, call `server.RevokeSession(grantID, revision)`, or `bridge.RevokeSession` on a bridge you built yourself, to cancel calls and close every socket for that revision. Keep the authenticator connected to the same revocation state so a new handshake cannot reuse the old grant. Set `tunnel.Config.Recheck` to test access again before each message of an admitted call. A denial ends that call only and leaves the rest of the connection running. Three limits are off by default: `CallTimeouts` bounds the total time of a method, `StreamIdleTimeout` ends a call that carries no message bytes, and `SocketIdleTimeout` closes a socket with no open call. Pings do not count as use. Both call limits report `DeadlineExceeded` and cancel the upstream request. Configure `tunnel.Config.Logger` for redacted per-OPEN records correlated by request and connection ID.

Build a fresh binding per server from shared declarations before registering handlers. WithRegistry makes New validate and freeze a private dispatch snapshot including admission middleware. WithTunnel reserves /_fw/grpc-ws, requires WithAuthenticator and gives each server its own drainable bridge. Reject missing handlers, foreign bindings, duplicate policy owners and undeclared operations. Validate all options before activation. A failed build discards the private binding and leaves the source registry reusable. A successful build rejects late mutations to that binding. No server writes to the shared contract.

Werks v1.15.1 routes HTTP, forms, SSE, SSR, batch and Invoke through the same active binding. Refuse to serve an unactivated binding. Two servers built in parallel from one contract must retain different handlers and policies.

Wrap preserves the identity result for downstream decisions. Public endpoints can serve anonymous content during credential failures. Protect resolves a predeclared check or returns a setup error. It gates a plain route before body reads, applies http.CrossOriginProtection for unsafe cookie requests and rejects unsafe cookie-authenticated requests with neither Origin nor Sec-Fetch-Site. Applications may add a CSRF token check after bounded form parsing. Never double-charge admission when an authorized route dispatches the same operation. Only a server-issued, invocation-local decision for the same principal and operation can be reused. A protected operation with no verified identity must fail even when called through an unexpected entry point. Werks Call metadata identifies a method. Resource authorization belongs in the typed service.

Wire checks the stream operation in Wrap before Werks commits SSE headers. Its middleware reuses that decision exactly once. Keep resource checks in the handler when a subscription changes objects. Credential expiry cancels the request. The optional [delivery guard](../delivery/delivery.go) installs Werks admission and queued-frame checks together. A real [SSE test](../delivery/delivery_native_test.go) revokes a credential while the first frame is awaiting permission to write. Applications supply the authoritative revision provider and resource recheck. Multi-instance revocation remains a v1 requirement.

## Local dispatch

Werks v1.15.1 supports direct invocation of registered queries and actions through the same middleware as HTTP RPC. A binding snapshots one shared registry for each server. Its activated registry exposes form and upload metadata through Descriptor. Procedure is the sealed query and action interface. Streams and uploads have their own typed definitions.

```go
func NewBinding(contract Registrar) *Binding
func (r *Registry) Descriptor(name string) (ProcedureDescriptor, bool)
func Invoke[In, Out any](ctx context.Context, reg Registrar, proc Procedure[In, Out], in In) (Out, error)
```

Package wire. The development server accepts query and action handlers through WithProcedure or WithPublicProcedure. Its Unary constraint combines rpc.Procedure with a typed Call. New builds a private Werks binding. Use `app.New(mux, s.SSROptions()...)` before other render setup hooks and `s.Binding()` with rpc.Invoke. Protected operations use identity.NewOperation(proc.Name()). Public handlers receive no principal. WithMethod and WithStreamMethod remain proposed.

Werks v1.15.1 passes the registry alone into rendering, which loses the binding needed to resolve shared declarations. It also marks only GET renders as read-only. SSROptions restores the active binding and read-only dispatch through app.WithSetup. Queries inherit verified identity, peer and request ID through the context. Raw credentials are excluded from the synthetic render request. Wrap independently refuses RPC actions on GET and HEAD. Keep the adapter until Werks passes the binding and marks every render read-only. See the [buffered, HEAD and deferred render tests](../wire/render_dispatch_native_test.go).

```go
func WithRegistry(contract *rpc.Registry) Option
func (s *Server) SSROptions() []app.Option
func WithProcedure[In, Out any](proc Unary[In, Out], handler func(context.Context, In) (Out, error), check Admission) Option
func BindAdmission[In, Out any](s *Server, proc Unary[In, Out]) (func(context.Context, func(context.Context) error) error, error)
func WithPublicProcedure[In, Out any](proc Unary[In, Out], handler func(context.Context, In) (Out, error)) Option
func WithStream[In, Out any](proc *rpc.StreamDef[In, Out], handler func(context.Context, In, *rpc.StreamWriter[Out]) error, check Admission) Option
func WithForm[In, Out any](proc rpc.FormProc[In, Out], decode func(map[string][]string) (In, error), handler func(context.Context, In) (Out, error), check Admission) Option
func WithUpload[Out any](proc *rpc.UploadDef[Out], handler func(context.Context, rpc.UploadedFile) (Out, error), check Admission) Option
func (s *Server) FormHandler(name string) (http.Handler, error)
func (s *Server) Binding() *rpc.Binding
func WithMethod[In, Out any](proc Unary[In, Out], method grpcws.Method[In, Out]) Option
func WithStreamMethod[In, Out any](proc *rpc.StreamDef[In, Out], method grpcws.Method[In, Out]) Option
```

BindAdmission validates an exact protected declaration at startup. Use the returned function when an adapter must check identity, permissions and limits before preparing a request. Its callback can call rpc.Invoke with the admitted context once for the same operation without a second charge. Return before waiting for a human decision. Admit each continuation separately.

Mount FormHandler(proc.Name) at the Werks form endpoint. Serve streams and uploads at /_fw/rpc/<name> inside Wrap. The wrapper admits those paths before parsing, holds concurrency until the response ends and cancels at credential expiry. Do not rewrite a different URL into the RPC path after Wrap or mount the binding directly outside Wire.

Set rpc.WithMaxUploadBytes and rpc.WithMaxUploadMemory at declaration. The memory threshold controls file spooling. Allow extra memory for fields and metadata. Set Go's process-wide `GODEBUG=multipartmaxparts=64` at startup for a 64-part ceiling. Share a Werks concurrency limiter across handlers using one spool volume. Budget at least the maximum body size times simultaneous uploads for file content, plus filesystem overhead. Use a dedicated temporary volume for a hard disk quota. Wire does not impose independent per-route part or disk limits. The [spooling test](../wire/upload_bounds_native_test.go) exercises overflow, contention, and cleanup.

## Shared methods

Werks v1.15.1 rpc/grpcws. Declare a full method name, streaming mode and request and response codecs once in the portable application package. Wasm, native gRPC, server registration and policy adapters consume the same typed descriptor.

```go
type MethodMode uint8

const (
	UnaryMode MethodMode = iota
	ServerStreamMode
	ClientStreamMode
	BidiStreamMode
)

type Method[In, Out any] struct {
	// immutable method and codec metadata
}

func NewMethod[In, Out any](fullPath string, mode MethodMode, request Codec[In], response Codec[Out]) (Method[In, Out], error)
func (m Method[In, Out]) FullPath() string
func (m Method[In, Out]) Mode() MethodMode
```

The [protobuf fixture](../interop/native/protobuf_test.go) covers all four modes with a generated grpc-go client and a typed Werks tunnel against one native service. Native protobuf interoperability requires compatible payloads and method paths. The descriptor binds codecs to application types. It cannot make an arbitrary encoding compatible with a protobuf service.

## WebSocket tunnel

**Implemented fallback on main.** [tunnel.Config](../tunnel/tunnel_native.go) binds full method names to HTTPS origins. Each OPEN requires an explicit identity outcome and a new service credential. A protected [integration test](../tunnel/lifecycle_native_test.go) checks cancellation at the HTTP/2 backend, separate trace parents and refusal during drain. Use a host allowlist and preserve the external scheme and host over TLS. The same-origin HTTP/1.1 handshake requires Origin and grpc-ws.v1. Keep method authorization, delegated audience and resource verification at the service.

**Remaining Werks integration.** Prefer HTTP/2 Extended CONNECT on Go 1.28 with HTTP/1.1 Upgrade as fallback. Select a mutually supported subprotocol. A browser chooses its handshake, so verify the negotiated protocol in a real connection.

```go
type Target struct {
	// validated upstream and method binding
}

func Route[In, Out any](m *Method[In, Out], upstream *url.URL) (Target, error)
func WithTargets(targets ...Target) ServerOption
func WithStreamInterceptor(interceptor Interceptor) ServerOption
func WithQueueBudgets(socketBytes, appBytes int64) ServerOption
```

For a configured Wire bridge require a complete route table and installed OPEN interceptor before mounting. Reject wildcard fallback. Extend the existing bridge. Authorize each OPEN before dialing. Forward only allowlisted metadata and registered methods. Native clients reach the same HTTP/2 service directly via ingress. The service verifies both paths and checks decoded resources. Enforce budgets across streams, drain both handshake types and reject a missing final status.

## Host routing

The [gateway package](../gateway/gateway_native.go) runs on a separate listener and forwards traffic to one fixed HTTP or HTTPS origin per public host. Procedure policy stays in the application. The optional `fw serve` integration uses `fw serve --wire <file> --app <absolute fw-wire executable>`; see the [adapter gateway guide](fw-adapter.md#gateway-mode) for its manifest, private management listener and shutdown behavior.

```go
type Gateway struct {
	// private fields
}

type Option func(*config) error

type Upstream struct {
	Target  *url.URL
	Ready   func(context.Context) error
	Limiter *rpc.ConcurrencyLimiter
}

func New(opts ...Option) (*Gateway, error)
func WithUpstream(host string, upstream Upstream) Option
func WithTrustedProxies(prefixes ...netip.Prefix) Option
func (g *Gateway) Handler() http.Handler
func (g *Gateway) Ready(ctx context.Context) error
func (g *Gateway) Shutdown(ctx context.Context) error
```

Supply a fast, cancellation-aware readiness snapshot for each host and a separate Werks limiter per app. A missing route or failed check returns 503. Transport errors return 502. `Ready` succeeds when at least one app is ready and admission is open. Mount it on a separate management listener with a bounded context. `Shutdown` stops admission and waits for active requests, including HTTP/1.1 upgrades and CONNECT tunnels. A canceled drain context cancels the remaining requests. The caller also shuts down the listener.

Only trust explicit proxy prefixes whose operators replace incoming forwarding headers. Each trusted proxy must send `X-Forwarded-For`. Werks resolves the client, host and scheme before Wire rebuilds the forwarded headers. Configure the app to trust the gateway's direct address. Do not grant access based on custom identity headers.

[Two-hop TLS HTTP/2 tests](../gateway/http2_native_test.go) verify framed bytes, response trailers and stream cancellation. [Upgrade tests](../gateway/upgrade_native_test.go) cover HTTP/1.1. CONNECT uses HTTP/1.1 hijacking and dials only the route's configured upstream; its authority selects the configured public host and is passed upstream as opaque data. HTTP/2 Extended CONNECT returns 501 because this handler does not expose the required bidirectional stream.

Wire delegates peer resolution to Werks v1.15.1 app.ResolvePeer. Use wire.WithBoundary to validate the incoming host and public origin before authentication and routing. Integrated boundary denials get request IDs and completion logs. Use boundary.New outside Wrap for independent composition if you handle rejected requests separately. Choose one installation.

```go
// Package wire
func WithBoundary(cfg boundary.Config) Option

// Package boundary
type Config struct {
	TrustedProxyCIDRs []string
	Hosts             []string
	PublicOrigins     []string
	CORS              *CORSConfig
	LogClientIP       bool
}

func New(cfg Config) (func(http.Handler) http.Handler, error)
```

The validated external host becomes r.Host. RemoteAddr retains the direct socket address. Use app.PeerFrom for the resolved client and identity.From for the authenticated principal. Access logs include peer_source and external_origin after validation. LogClientIP opts into recording the resolved address. The [trusted peer tests](../wire/peer_native_test.go) compare HTTP and RPC identity, logging and PerClient quota keys.

## Request policies

Package wire. Require WithRegistry for procedure configuration. Verify descriptor ownership, kind and binding at startup. Bind each unary method to a query or action and each server stream to its matching StreamDef. Use WithMethodLimits and WithMethodOperation for gRPC-only methods such as bidirectional calls. Reject duplicate bindings and conflicting registrations.

```go
type LimitOption func(*limits) error

type Scope uint8

const (
	PerClient Scope = iota + 1
	PerTenant
	PerSubject
	PerAgent
)

type Quota interface {
	Allow(ctx context.Context, key string) (allowed bool, retryAfter time.Duration, err error)
}

func WithLimits(op identity.Operation, opts ...LimitOption) Option
func WithMethodLimits[In, Out any](method *grpcws.Method[In, Out], opts ...LimitOption) Option
func WithRate(scope Scope, limiter *rpc.RateLimiter) LimitOption
func WithQuota(scope Scope, provider Quota) LimitOption
func WithConcurrency(limiter *rpc.ConcurrencyLimiter) LimitOption
func WithTimeout(d time.Duration) LimitOption
```

WithRate calls Werks Allow with a local key. WithQuota uses a shared atomic provider for fleet limits. All keys include app and operation. PerClient uses the verified peer address for anonymous operations, including login. PerTenant adds the verified tenant. PerSubject extends PerTenant with issuer and subject. PerAgent also adds the verified client ID. Fail closed if a required dimension or provider is missing. Charge once at the service. Reject duplicate rate rules for one scope.

For anonymous login use WithPublicProcedure with a PerClient rate or quota. Configure the application audience through WithAuthenticator and install WithBoundary or app.ResolvePeer. New rejects identity-based scopes on public procedures. Missing peers fail closed before debit. Public handlers never receive an authenticated principal.

WithConcurrency reserves local capacity through handler completion. Share one limiter across procedures that use the same upstream. WithTimeout bounds unary work or Wire stream admission including queue time. A shorter parent deadline always wins. The stream setup budget ends when Wire admits the subscription. Werks separately bounds its pre-header callback. Request cancellation and credential expiry still end the stream. Configure retries only in the initiating client.

## Identity and access

Package identity. Authenticate once at the request boundary. Authorize each operation using the verified subject, tenant and resource. The application continues to own its shared user type and Werks session store.

```go
type Principal struct {
	Subject   string
	ClientID  string
	Tenant    string
	Issuer    string
	Scopes    []string
	Audience  string
	GrantID   string
	Revision  uint64
	Delegated bool
	ExpiresAt time.Time
}

type Resource[T any] struct {
	Tenant string
	Value  T
}

type Outcome struct {
	// private state, zero value fails closed
}

func Allow() Outcome
func Deny(code fwerr.Code) Outcome
func Unavailable() Outcome
func Unauthenticated() Outcome

type Credential struct {
	// short-lived credential headers
}

func NewCredential(header http.Header) (Credential, error)
func (c Credential) Header() http.Header

type Authenticator interface {
	Authenticate(ctx context.Context, credential Credential, audience string) (Principal, Outcome)
}

type Operation struct {
	// comparable server-owned identity
}

func ForProcedure(proc rpc.Descriptor) Operation
func NewOperation(name string) (Operation, error)

type Authorizer[T any] interface {
	Authorize(ctx context.Context, p Principal, op Operation, resource Resource[T]) Outcome
}

func From(ctx context.Context) (Principal, bool)
func Require[T any](ctx context.Context, op Operation, resource Resource[T], authorizer Authorizer[T]) error
```

Expected audiences come from trusted startup configuration. Wrap, tunnel handshakes and first-party service calls use their configured application audience. Workers supply the receiving service’s configured audience. MCP authenticates independently with its canonical resource URL and accepts only bearer credentials. Never derive an audience from request headers, host, path, token claims or tool input. Reject empty configuration, and return 401 on audience mismatch before admission. Providers verify the token includes the exact required audience and set Principal.Audience to that verified value. Wire verifies that the returned audience equals the configured value even on provider allow. Require single-audience MCP tokens and reject an application token that also grants the MCP audience. Cookies are valid only for the app.

NewCredential copies only Cookie and Authorization. Reject duplicate or ambiguous configured credentials before use. Header returns a defensive copy. A cookie adapter can build a request with those headers and the caller context for CookieCodec.VerifyRequest. A worker calls Server.Authenticate with its own short-lived service credential and configured audience. It returns a verified context only on allow. Jobs never deserialize a principal from a payload.

The [worker credential example](../wire/worker_identity_native_test.go) sends an opaque bearer token to a protected HTTPS receiver. The application looks up the token digest and verifies the issuer, audience and expiry before checking the service subject and scope. The immutable in-memory grants are a test fixture. A deployed provider must consult current revocation and authorization state. See the [two-pool session test](../providers/sql/pgsession/) for shared cookie revocation.

GrantID identifies the session or grant. Revision tracks membership and permission changes. Delegate requires a live verified user, resolves a server-managed grant through the configured Delegator and narrows rights and expiry. Verify the same issuer, subject and tenant, require a verified client and set Delegated on the returned child context. Never let nested calls clear delegation. A first-party client ID alone does not imply delegation. MCP and in-app assistant dispatch must require delegated contexts.

Derive one stable operation per registered procedure. Its gRPC binding inherits it. Declare a standalone operation once for a route, job or gRPC-only method. Use that same value wherever the service is called. Never select it from caller text. Reject zero operations, collisions and mismatched adapter bindings.

Require checks the verified principal and tenant before calling the resource policy. One Authorizer[Post] can compare read, edit and delete operations across transports. Plain HTTP handlers and workers need no gRPC imports. A worker must establish its own verified service identity or revalidate an explicit delegation. Only explicit allow returns nil. Map missing or invalid credentials to 401, denial to 403 and unavailable or zero outcome to 503. The typed handler resolves the resource from authoritative state and returns any error before disclosing a result or committing a write.

Package wire. Inject authentication and method admission at construction. Store raw credentials in a short-lived opaque Credential. An absent admission rule denies protected access.

```go
type Admission func(context.Context, identity.Principal) identity.Outcome

type Delegator interface {
	Delegate(ctx context.Context, user identity.Principal, grantID string) (identity.Principal, identity.Outcome)
}

func WithAuthenticator(appAudience string, provider identity.Authenticator) Option
func WithDelegator(provider Delegator) Option
func WithOperation(op identity.Operation, check Admission) Option
func WithPublic(proc rpc.Descriptor) Option
func WithAdmission(proc rpc.Descriptor, check Admission) Option
func WithMethodOperation[In, Out any](method *grpcws.Method[In, Out], op identity.Operation) Option
```

WithAdmission registers the sole check for ForProcedure(proc). Protect reuses it. WithOperation defines a standalone check and WithMethodOperation binds a gRPC-only method to one. Reject duplicate or missing checks before serving.

WithPublic permits anonymous use. From returns a principal only when verified. Public routes may personalize for that principal with private, no-store responses. Without verified identity serve only public data. Reject Werks PublicCacheable on protected or personalized operations. For explicit PublicCacheable queries remove identity and require identical output for every caller. Invalid credentials cannot downgrade a protected call to public access. A public action still enforces origin and CSRF controls where applicable.

For delegated calls, Subject identifies the user and ClientID identifies the verified OAuth client. Resolve both through the credential provider. Client metadata cannot establish either identity.

## Tokens

Optional identity provider sketches beyond the v1 contract. Only Authenticator is required for v1 credential verification. A service that verifies access tokens can operate without issuing them. Keep signing material and refresh credentials outside shared client state. Grant, Requirements and TokenSet are provider-neutral contracts still under review.

```go
type Verifier interface {
	Verify(ctx context.Context, token string, req Requirements) (Principal, Outcome)
}

type Issuer interface {
	Issue(ctx context.Context, grant Grant) (TokenSet, Outcome)
}

type Refresher interface {
	Rotate(ctx context.Context, refreshToken string) (TokenSet, Outcome)
}

type Revoker interface {
	Revoke(ctx context.Context, grantID string) Outcome
}
```

Ignore returned values unless the outcome explicitly allows use. Rotate atomically. A rejected refresh is an authentication failure and an unavailable verifier is a service failure. Enforce credential expiry and the configured revocation window on open streams.

## Production MCP

The optional [MCP adapter](../mcp/README.md) mounts stateless Streamable HTTP with the official Go SDK. Configure a dedicated Wire server for the resource audience. Its binding supplies the registry. Configure PerAgent quotas through Wire. Keep developer MCP in fw. Queries and actions both require exact protected Werks declarations. Provide the review page URL separately for each action.

```go
type Server struct {
	// private registry and SDK adapter
}

type Option func(*config) error

type ResourceConfig struct {
	URL                 *url.URL
	ApplicationAudience string
	Issuers             []string
	Origins             []string
	AllowMissingOrigin  bool
}

func New(s *wire.Server, resource ResourceConfig, opts ...Option) (*Server, error)
func (s *Server) Handler() http.Handler

type ActionBinding[In any] struct {
	Prepare func(context.Context, In) (string, error)
	Resume  func(context.Context, In, string) error
}

func ApprovalReference(ctx context.Context) (string, bool)

func WithQueryTool[Args, In, Out, Result any](
	proc *rpc.QueryDef[In, Out],
	name, scope string,
	input func(context.Context, Args) (In, error),
	output func(context.Context, Out) (Result, error),
) Option

func WithActionTool[Args, In, Out, Result any](
	proc *rpc.ActionDef[In, Out],
	name, scope, approvalPageBase string,
	binding ActionBinding[In],
	input func(context.Context, Args) (In, error),
	output func(context.Context, Out) (Result, error),
) Option
```

Start with no tools. Derive schemas from Args and Result. These can be the shared Go types when safe. The callbacks restrict model-visible fields while the registered handler keeps its original In and Out. Verify the declared scope in addition to normal procedure policy. Dispatch through rpc.Invoke.

Mount MCP outside app cookie authentication. Reject the application audience as an MCP resource at startup. Never reuse an ambient app principal or pass an MCP token to an ordinary RPC endpoint. Only the registered adapter may invoke an opted-in procedure under the verified delegated context. Require a fixed trusted HTTPS approval page for mutating tools. Startup checks the exact protected declaration, both projections and both approval callbacks. Prepare persists the reviewed input. Resume must verify the client's reference against that record and current authority before dispatch. The action handler reads ApprovalReference from context. It must recheck the binding and consume approval transactionally with the write and replay result. Wire cannot inspect the application's transaction or enforce its implementation. The tool cannot supply a browser execution mode. No automatic stream conversion.

## Assistant drafts

The [draft package](../draft/stream.go) runs one synchronous producer per attempt. A producer reports the encoded byte count for each event. The [editor example](../examples/draftreview/) measures preview and field bytes itself and validates the completed candidate. No model SDK is required.

```go
type Limits struct {
	MaxChunks int
	MaxBytes  int64
}

type Event[T any] struct {
	RunID    string
	Revision uint64
	Sequence uint64
	Bytes    int
	Value    T
}

type Producer[T any] func(ctx context.Context, emit func(value T, bytes int) error) error
func New[T any](runID string, revision uint64, limits Limits, produce Producer[T]) (*Stream[T], error)
func (s *Stream[T]) Run(ctx context.Context, consume func(Event[T]) error) error
```

`Run` returns the first failure and waits for any active callback. Never retry a paid call automatically. A host must bound provider input and response sizes independently of reported event counts. The following application contract describes the planned Werks transport integration.

Example application package shared. The browser and server import these types directly. The model may suggest only editable fields. The server assigns run identity and sequence numbers. The client associates each subscription with its starting revision and ignores all callbacks from superseded subscriptions. Keep the complete suggestion separate from live form values.

```go
type PostDraft struct {
	Body string
}

type DraftRequest struct {
	OperationID  string
	BaseRevision uint64
	Draft        PostDraft
}

type DraftEvent struct {
	RunID     string
	Sequence  uint64
	Delta     string
	Candidate *PostDraft
}
```

Example application package assistant. The server owns this provider interface. The host binds it to a Werks stream and supplies a fake for deterministic tests. No model dependency enters the shared package or Wire core.

```go
type Drafter interface {
	Suggest(ctx context.Context, draft shared.PostDraft, emit func(string) error) (shared.PostDraft, error)
}
```

Emit bounded preview text synchronously. Stop on cancellation or a send error. Deliver one validated candidate as the final event on success. Keep it staged until clean completion. Each event carries either a nonempty delta or a candidate. Stream errors, cancellation and premature EOF leave no applicable candidate. Reconnect must never silently start a second run.

Review changes against the base revision in the typed form. Group accepted local edits in rx.CommandHistory. Publishing requires a separate authorized action. Reverting a committed edit requires an explicit compensating procedure and a current revision check.

## Server rendering

Proposed in Werks app. Wire supplies a policy by resolved route pattern. Apply it after guards and before loaders for buffered and streaming renders. Use a dedicated Werks limiter. Its existing configuration bounds queue size and wait time.

```go
type RenderPolicy struct {
	Limiter       *rpc.ConcurrencyLimiter
	Timeout       time.Duration
	ShellFallback bool
}

func WithRenderPolicy(selectPolicy func(context.Context, string) RenderPolicy) HandlerOption
```

The zero policy preserves existing rendering. A positive timeout includes queueing, loaders and rendering within the parent deadline. A shell requires an eligible GET, successful access checks, no committed response and a live request. Preserve redirects, denials and required loader errors. Never retry a render.

Wire derives app.WithCacheScope from verified identity and authorization revision. Keep personalized HTML private and out of shared caches. Project browser-safe values before hydration. Preserve flushing and cancellation through all middleware.

## HTML fragments

Werks v1.15.1 renders an isolated subtree with (*app.App).RenderFragment. Wire uses the returned HTML and CSS without document state. Package fragment negotiates the HTTP response before application code invokes an action.

```go
type Variant uint8

const (
	Document Variant = iota
	HTMX
	HTMLeX
)

type View func(context.Context, *http.Request) (h.Node, error)
type CSSURL func(string) (string, error)
type Option func(*handlerConfig) error

func Negotiate(header http.Header, r *http.Request) (Variant, error)
func New(werks *app.App, document http.Handler, view View, opts ...Option) (http.Handler, error)
func WithCSSURL(resolve CSSURL) Option
```

The two optional Wire packages below use the same registered queries, actions and Widgets nodes as full pages. Validate enhanced paths and target IDs before writing. Keep generated selectors and response headers under application control. Use one browser runtime per region.

## htmx

Package wire/htmx. Use standard HTTP handlers and the original htmx browser library. Treat HX headers as representation hints. A history restore on a navigable route takes precedence over a partial response.

```go
type Swap uint8

const (
	InnerHTML Swap = iota + 1
	OuterHTML
	BeforeEnd
	AfterBegin
	BeforeBegin
	AfterEnd
	Delete
	None
)

func IsRequest(r *http.Request) bool
func IsHistoryRestore(r *http.Request) bool
func Vary(header http.Header)
func Action(method, path string) (h.Item, error)
func Target(id string, swap Swap) ([]h.Item, error)
func OutOfBand(swap Swap) (h.Item, error)
func Retarget(header http.Header, id string, swap Swap) error
func Trigger(header http.Header, event string) error
func Redirect(header http.Header, path string) error
func Write(ctx context.Context, w http.ResponseWriter, status int, node h.Node) error
```

Write sends HTML without an envelope. Compose the main row and out-of-band counter with h.Fragment. The example uses a configured 422 swap rule to target the error region. Return 204 without a body for no swap. Merge Vary on both the page and partial responses.

## HTMLeX

Package wire/htmlex. Use a dedicated fragment route with the original HTMLeX browser runtime. Action emits a validated verb attribute. New accepts a stable target ID and builds the target expression from a checked strategy. A zero Fragment is invalid.

```go
type Strategy uint8

const (
	InnerHTML Strategy = iota + 1
	OuterHTML
	Append
	Prepend
	Before
	After
	Remove
)

type Fragment struct {
	// validated target, strategy, optional status and node
}

func Action(method, path string) (h.Item, error)
func New(id string, strategy Strategy, node h.Node) (Fragment, error)
func (f Fragment) WithStatus(status int) (Fragment, error)
func Emit(header http.Header, signal string, delay time.Duration) error
func IsRequest(r *http.Request) bool
func Write(ctx context.Context, w http.ResponseWriter, renderer *app.App, fragments ...Fragment) error
func WriteValidation(ctx context.Context, w http.ResponseWriter, renderer *app.App, fragments ...Fragment) error
func Stream(ctx context.Context, w http.ResponseWriter, renderer *app.App, next func(context.Context) (Fragment, error)) error
```

Write validates all fragments before committing. Write uses HTTP 200 with fragment status 422 for older clients. WriteValidation requires every fragment to carry status 422 and returns HTTP 422 for opted-in HTMLeX 1.3 controls. Buffered and streamed responses have a 1 MiB total encoded limit. An empty stream sends 204. Authentication, access and server errors keep their HTTP status. Emit is reserved for successful responses. Stream flushes a complete fragment at a time until io.EOF, cancellation or failure. Previously flushed updates cannot be rolled back.

## Persistent records

Package store. The development Reader[T] is a concrete SQL reader. Read and List require a verified Scope, and results carry Record[T] revisions. Cursor claims are authenticated and visible. Keep sensitive data out of ordering keys and enforce tenant restrictions in SQL. The proposed provider interface below is still under review. Use a small typed reader for the feed and Werks db.Queryer for SQL execution. A concrete application repository binds either a connection pool or a transaction. Keep writes in the same transaction as the outbox record and scheduled work.

```go
type Cursor string

type Page[T any] struct {
	Items []T
	Next  Cursor
}

type Reader[T any] interface {
	Read(ctx context.Context, key string) (T, error)
	List(ctx context.Context, after Cursor, limit int) (Page[T], error)
}
```

Use Werks db.InTx for transactions. Require stable ordering and bounded pages. Verify each opaque cursor against the current tenant, principal scope, query, order and expiry. Reapply tenant restrictions in SQL. MySQL, PostgreSQL and SQLite adapters own dialect-specific writes and locking. The proposed fw migrate command applies reviewed migrations.

## Cache

Package cache. Development builds use a process-local memory backend. Pass a Limits value to cache.New and use Key{Scope, Name} for reads and invalidations. Set a Size callback to account for payload bytes. The shared backend interface and cross-instance invalidation below remain proposed.

Share the application's Go type with the persistent store. A zero value can be a hit. The boolean distinguishes a miss and the error reports a provider failure.

```go
type Backend[T any] interface {
	Lookup(ctx context.Context, key string) (T, bool, Revision, error)
	Publish(ctx context.Context, key string, rev Revision, value T, ttl time.Duration) (bool, error)
	Invalidate(ctx context.Context, key string) error
}

type Revision string

type Cache[T any] struct {
	// private backend and in-flight loads
}

func New[T any](backend Backend[T]) *Cache[T]
func (c *Cache[T]) Lookup(ctx context.Context, key string) (T, bool, error)
func (c *Cache[T]) Invalidate(ctx context.Context, key string) error
func (c *Cache[T]) Load(ctx context.Context, key string, ttl time.Duration, fetch func(context.Context) (T, error)) (T, error)
```

Return a revision on every miss using a backend incarnation and one of a fixed number of shard epochs. Invalidate removes the key and advances its shard atomically. Publish compares the captured revision atomically. Scope shared loads by authorized key and revision. Keep Put private. Never cache a failed load or join a stale fill. Publish invalidations on a fixed set of outbox shards in the write transaction. Every instance follows all invalidation shards independently of user subscriptions. Bypass stale caches during recovery.

## Events and jobs

Package event. The feed saves ordered events in a transactional outbox. Each instance follows its own durable cursor for live updates and cache invalidation. Notifications are optional wake-ups. Commit order comes from the log.

```go
type Event[T any] struct {
	ID       string
	Sequence uint64
	Value    T
}

type Topic[T any] interface {
	Publish(ctx context.Context, tx *sql.Tx, stream string, value T) (Event[T], error)
	Subscribe(ctx context.Context, stream string, after uint64, receive func(context.Context, Event[T]) error) error
}
```

Publish appends to the caller’s SQL transaction. No event is visible before commit. Subscribe replays after the authorized stream cursor, advances only after callback success and reports a retention gap. Use a staged in-memory fixture for tests and PostgreSQL LISTEN/NOTIFY for wake-ups in production. Reconcile the outbox periodically and after reconnect. Do not place the only copy of a post in a notification.

Package job. Enqueue inside the same SQL transaction as the post. A durable queue leases work to one worker at a time. A crash after the effect can cause another delivery, so workers deduplicate by scoped key.

```go
type Queue[T any] interface {
	Enqueue(ctx context.Context, tx *sql.Tx, key string, runAt time.Time, value T) error
	Run(ctx context.Context, handle func(context.Context, string, T) error) error
}

func Stop(err error) error
```

Stop wraps a terminal failure for reconciliation and disables automatic retries. Persist attempt count, lease generation and next due time. Reject stale acknowledgements. Bound retries with backoff and retain terminal failures for inspection. A recurring schedule gives each occurrence a distinct stable key.

The [PostgreSQL implementation](../providers/sql/README.md#postgresql-outbox-and-job-queue) exposes explicit leases. Use `Queue.ClaimOrdered(ctx, worker, lease)` for a dedicated queue with increasing keys per scope. The [feed example](../providers/sql/examples/feedcommit/summary.go) owns the worker loop and uses the outbox sequence to preserve feed order through retries. The generic interface above remains a proposal.

## Durable replay

Proposed in Werks rpc, separate from the existing IdempotencyStore. Bind a replay store to the application write transaction. A claim either reserves a new operation or returns an identical committed result. Reject a digest mismatch. Roll back reservations with the transaction.

```go
type ReplayKey struct {
	App, Tenant, Issuer, Subject, ClientID string
	Method, OperationID                    string
	Delegated                              bool
}

type ReplayResult struct {
	Version    uint32
	Code       string
	Body       []byte
	GrantID    string
	ApprovalID string
}

type ReplayStore interface {
	Claim(ctx context.Context, key ReplayKey, digest [32]byte, expiresAt time.Time) (prior ReplayResult, found bool, err error)
	Complete(ctx context.Context, key ReplayKey, result ReplayResult) error
}
```

Compute the digest from versioned canonical input. Serialize the approved response and public outcome only. Commit the claim, approval consumption, business changes, event, job and result together. Reauthorize before returning prior data. Do not hold transactions across user confirmation or remote calls.

## Approved actions

Optional package wire/commit. Register the application action through Bind before constructing the server. It installs the sole handler through Werks. Bind the replay store and approval consumer to the same transaction as the business callback.

```go
type Action[In, Out any] struct {
	// sealed registration, registry identity and transaction dependencies
}

type Approval struct {
	ID        string
	Key       rpc.ReplayKey
	GrantID   string
	Revision  uint64
	Digest    [32]byte
	ExpiresAt time.Time
}

type Store interface {
	Replay(tx *sql.Tx) rpc.ReplayStore
	Prepare(ctx context.Context, approval Approval, input []byte) error
	Pending(ctx context.Context, id string) (Approval, []byte, error)
	Confirm(ctx context.Context, approval Approval) error
	Cancel(ctx context.Context, approval Approval) error
	Consume(ctx context.Context, tx *sql.Tx, approval Approval) error
}

func Bind[In, Out any](
	reg rpc.Registrar, proc *rpc.ActionDef[In, Out], db *sql.DB, store Store,
	operationID func(In) string, retention time.Duration,
	canonical func(In) ([]byte, error),
	authorize func(context.Context, *sql.Tx, In) error,
	apply func(context.Context, *sql.Tx, In) (Out, error),
) (*Action[In, Out], error)
```

Require a nonempty operation ID, positive retention and deterministic versioned encoding. Hash the normalized input used by apply. Scope keys to the canonical operation across transports and distinguish delegated from direct calls. Bind the grant and approval ID to the immutable replay record for delegated work. Never return a previous grant’s result.

The SQL module implements a private SSR page through [`pgapproval.NewPage`](../providers/sql/pgapproval/page.go). Mount it on the app origin with the [human session and grant checks](../providers/sql/README.md). The [SDK fixture](../mcp/elicitation_test.go) verifies URL elicitation and continuation handling separately. The [action adapter test](../mcp/action_test.go) checks that a client reply cannot bypass server authorization.

Prepare stores an expiring request and the exact reviewed input. Pending serves the trusted review page after user verification. Confirm conditionally changes that same pending record after CSRF and user checks. Consume must compare the persisted approval with the freshly derived key, grant, revision, digest and expiry and atomically transition approved to consumed. Cancel invalidates pending or approved work conditionally. Reject confirmation after cancellation or consumption. Require approval whenever the server principal is Delegated, for MCP and in-app calls alike.

Check current access in the transaction even on replay. For new delegated work verify and consume approval before apply. Complete the replay record before commit. Verify the registered handler still matches at sealing. A matching authorized replay returns the stored result without applying or consuming again. Never expose the raw apply callback as a tool.

## Test support

Package wiretest provides isolated fixtures for the real admission path,
deterministic identity outcomes, scoped typed records and bounded cache
behavior. The caller's token and audience are checked before Wire admission;
`Invoke` dispatches through the sealed Werks binding and registered procedure
policy. Use `testing/synctest` for expiry and `testing.TB` cleanup for owned
servers.

```go
type Caller struct {
    User identity.Principal
    Token string
    Outcome identity.Outcome
}
func New(t testing.TB, opts ...wire.Option) *wire.Server
func Invoke[In, Out any](ctx context.Context, s *wire.Server, proc rpc.Unary[In, Out], in In) (Out, error)
func NewMemoryReader[T any](records []ReaderRecord[T], maxPage int) (*MemoryReader[T], error)
```

`Caller` supports explicit allow, deny, unavailable and unauthenticated
outcomes. `MemoryReader` provides stable, bounded pages scoped by tenant and
principal. It does not model SQL durability. The examples and tests cover
parallel servers, wrong audiences, cancellation, expiry, setup failure,
foreign procedure descriptors, policy denial and bounded cache isolation. Use real
databases and connections for transaction and transport guarantees.

## File storage

The [object service](../object/object.go) accepts a signer, an atomic repository and a Wire `identity.Authorizer[string]`. Mount it behind authentication. The application chooses allowed resource identifiers, sizes and content types. Enforce policy for `object.upload.start`, `object.upload.complete` and `object.download` separately.

```go
func New(signer Signer, repo Repository, cfg Config) (*Service, error)
func (s *Service) Start(ctx context.Context, resource string, size int64, mediaType string, ttl time.Duration) (Upload, error)
func (s *Service) Complete(ctx context.Context, id string) (Object, error)
func (s *Service) Download(ctx context.Context, id string, ttl time.Duration) (*url.URL, error)
func (s *Service) Cleanup(ctx context.Context) error

type Signer interface {
	SignUpload(ctx context.Context, key string, size int64, mediaType string, expiresAt time.Time) (Upload, error)
	VerifyUpload(ctx context.Context, key string) (VerifiedUpload, error)
	DownloadURL(ctx context.Context, key, version string, expiresAt time.Time) (*url.URL, error)
	DeleteStaging(ctx context.Context, key string) error
}
```

Return the upload ID and signed PUT instructions only to the authorized caller. Keep staging keys unique and quarantine objects until verification. The signer must enforce create-only writes, exact signed length and media type, HTTPS, absolute expiry and immutable version reads. Verify content independently when an application needs file inspection. Wire compares provider metadata and cannot inspect content from a URL alone.

An intent belongs to one audience, tenant, issuer, subject, client, grant and revision. The repository must atomically reject expired or cleanup-claimed intents and duplicate completions. Run `Cleanup` periodically. Each call leases one bounded batch of abandoned uploads, and deletion must be idempotent. A provider must also handle late writes already in flight when a URL expires.

A signed URL is a bearer capability. Never log it. A changed grant prevents new links for the prior scope. Existing links can remain usable until expiry, capped at the issuing principal's deadline. The [local HTTPS test](../object/http_test.go) verifies constrained PUTs and pinned downloads after an overwrite. The optional [S3 module](../providers/s3/README.md) provides a MinIO-compatible signer and requires bucket versioning.

## Errors and status codes

Package wire. Preserve public Werks RPC errors and field validation details. Keep error classification separate from writing a response. Use the existing Werks registry for framework codes.

```go
type ErrorMapper interface {
	Map(ctx context.Context, err error) *rpc.StatusError
}

func WithErrorMapper(mapper ErrorMapper) Option
```

Return 401 for missing credentials, 403 for denied access, 429 for caller quota and 503 for provider failure. Preserve the original Werks 426 response. On gRPC and the tunnel, a retired build gets FailedPrecondition with fw-reload-required and fw-build trailers. A generic precondition failure must never trigger a reload.

`writeError` emits one sanitized JSON error response before commitment, keeps only status-appropriate `Retry-After`, `WWW-Authenticate` and retired-build headers, and omits the body for HEAD. It never exposes wrapped provider errors. `errors_native_test.go` covers the HTTP and RPC status mapping table and the safe response rules. Werks batches retain each entry's result inside their outer HTTP response; see `dispatch_native_test.go`.

Package dependency owns optional retries at the initiating dependency call. A zero policy makes one attempt. More attempts require an explicitly replay-safe operation, a caller deadline and a shared Werks retry budget. By default only 429 and 5xx errors are retryable; capped exponential backoff uses jitter and treats valid `Retry-After` as a minimum. A retry that cannot fit the deadline or budget stops without another call. Middleware, the gateway and the tunnel do not retry.

```go
type Policy struct {
    MaxAttempts int
    ReplaySafe bool
    Breaker *rpc.CircuitBreaker
    Budget *rpc.RetryBudget
    Retryable func(error) bool
    RetryAfter func(error) string
    BaseDelay, MaxDelay time.Duration
}

func Do[T any](ctx context.Context, policy Policy, call func(context.Context) (T, error)) (T, error)
```

`dependency/retry_test.go` uses `testing/synctest` for delta and date `Retry-After`, deadline exhaustion, jitter, cancellation, unsafe retries and breaker isolation. The tunnel and rollout tests cover terminal gRPC status and retired-build behavior.

## Health and logging

Werks owns both probe endpoints through app.WithHealthChecks. Wire supplies checks and drain state through HealthOptions. Required failures affect readiness. Optional failures report degradation.

```go
func WithRequiredCheck(name string, check func(context.Context) error) Option
func WithOptionalCheck(name string, check func(context.Context) error) Option
func (s *Server) HealthOptions() []app.HandlerOption
```

Package wire. Send structured logs to stdout. The collector owns rotation and retention. Only authorized operators may access detailed status.

```go
func WithLogger(logger *slog.Logger) Option

type Status struct {
	Ready         bool
	Degraded      bool
	ObservedAt    time.Time
	ActiveStreams int
	ActiveSSE int64
	Checks int
	UnhealthyChecks int
	DroppedLogs   uint64
}

func (s *Server) Draining() bool
func (s *Server) Status() Status
```

Status reads the latest observation from the Werks readiness handler. Missing, stale or failed checks count as unhealthy. The legacy `ActiveStreams` field counts requests tracked by Wire, including the monitor request. `ActiveSSE` counts handlers registered with `wire.WithStream` while they execute. It excludes the monitor's own subscriptions and gRPC streams.

## Operator monitor

Declare a dedicated operation with `wire.WithOperation` when constructing the server. Apply its quota with `wire.WithLimits`. Pass the same server to `operator.New` and put the operation in `operator.Config.Operation` alongside `ApplicationID`, `Access` and `Revision`. Both returned handlers already include `Server.Wrap` and `Server.Protect`. Mount them directly on a private mux, outside `/_fw/` and separate from the public probes. The [live HTTP tests](../operator/live_native_test.go) exercise the setup.

```go
func New(server *wire.Server, cfg Config) (*Monitor, error)
func (m *Monitor) Handler() http.Handler
func (m *Monitor) StreamHandler() http.Handler
func Stream(reg *rpc.Registry) *rpc.StreamDef[struct{}, Snapshot]
```

Mount `monitor.Handler()` at `/ops/status`. For a custom SSE client, mount `monitor.StreamHandler()` at `/ops/live`. For the standard Werks client, use `stream := operator.Stream(rpc.NewRegistry())` and register the exact path `/_fw/rpc/operator.status` on the private mux with `http.StripPrefix("/_fw/rpc", monitor.StreamHandler())`. Stripping the prefix keeps the monitor isolated from the app's RPC dispatcher. Subscribe with `stream.SubscribeWith`, an empty `struct{}{}`, `rpc.SingleAttempt()` and an `rpc.OnDone` callback that clears the displayed snapshot. Cancel when the view is disposed.

Use GET for JSON. POST `{}` as `application/json` for Werks SSE. Neither accepts query parameters. Use the same credential and browser origin protections as the app. The application fixes the app ID at startup. Only a non-delegated principal with tenant and positive revision can subscribe. `Access` checks the operator role and the named app, and `Revision` reads the authoritative credential revision. Both must honor cancellation and reflect current grants. Wire checks again before each queued frame. The default is 16 subscribers, a five-second refresh, one buffered frame and a five-second write deadline.

The snapshot reports app-wide totals. Pass the same registry used with `wire.WithRPCMetrics` and the same `render.Admission` used with `app.WithSSRAdmission`. Omit either to leave that section unavailable. `Waiting` counts outstanding limiter calls and `TotalWait` includes uncontended acquisition overhead. `admission.Wrap` measures time to first committed response for GETs, including successful flushes. Only a fully written overload shell increments `Fallbacks`. JSON durations are nanoseconds.

For optional recent activity, call `operator.NewActivity(capacity)` once per app and `Record` at the delegated call boundary with the verified request context, declared operation and fixed outcome. Each operator sees at most 16 entries from their tenant. The ring is process-local and accepts no payloads or raw diagnostics. Keep mandatory audit records in the durable sink. Use server-generated request IDs and public-safe identity labels.
