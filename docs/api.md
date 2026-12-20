# GoWebFrameWire API proposal

Design draft. These are proposed Go declarations for discussion. No Wire package is available to import. Each section names its package. Opaque types stand for implementation details.

## Server lifecycle

Package wire. Compose a Werks application with an ordinary HTTP handler. Validate options before accepting traffic. The host retains ownership of listeners, database pools and loggers it provides.

```go
type Server struct { /* private fields */
}
type Option func(*config) error

func New(opts ...Option) (*Server, error)
func (s *Server) Handler(next http.Handler) http.Handler
func (s *Server) Shutdown(ctx context.Context) error
```

Shutdown marks the server unready, stops new streams and drains owned work until the deadline. It is safe to repeat. The host shuts down its own HTTP listener.

## Middleware

Package wire. Compose handlers once at startup. The first wrapper enters first and exits last. A wrapper continues by calling the next handler once, or writes a response and returns early.

```go
func Chain(next http.Handler, middleware ...func(http.Handler) http.Handler) http.Handler

func (s *Server) RPCMiddleware() rpc.Middleware
func (s *Server) GRPCInterceptor() grpcws.Interceptor
```

Register RPCMiddleware through rpc.WithMiddleware for HTTP and in-process server rendering. Register GRPCInterceptor through grpcws.Server.Use on a typed Werks server. An opaque proxy still needs authorization at the terminating service.

## WebSocket tunnel

Package wire. A browser opens one secure WebSocket using grpc-ws.v1. Each logical stream becomes one HTTP/2 request to a configured gRPC service. A native gRPC client can use the same service directly.

```go
type TunnelConfig struct {
	Upstream      *url.URL
	Origins       []string
	MaxStreams    int
	MaxQueueBytes int64
}

func (s *Server) Tunnel(cfg TunnelConfig) (http.Handler, error)
```

Mount the returned handler on a dedicated path with http.ServeMux. Reuse Werks framing and the HTTP/2 bridge. Validate browser origins, authorize each method and bound queued bytes across the connection. Cancelling one call leaves other calls active.

Unary, server streaming, client streaming and bidirectional streaming are interoperability targets. Preserve gRPC status and trailers. HTTP 200 alone cannot confirm success.

## Host routing

Package wire. Serve multiple Werks apps behind one listener. Configure the upstream by hostname at startup. Reject duplicate routes and keep unknown hosts isolated.

```go
type Upstream struct {
	Target      *url.URL
	ReadyPath   string
	MaxInFlight int
}

func WithUpstream(host string, upstream Upstream) Option
func WithTrustedProxies(prefixes ...netip.Prefix) Option
```

MaxInFlight applies to ordinary requests. Reserve separate budgets for streams and sockets. Trust forwarding data only from configured peers. Reuse the standard library's reverse proxy and preserve Werks build and asset headers.

## Request policies

Package wire. Attach policy to a shared Werks procedure. Queries, actions and streams already expose Name. Keep the typed handler and shared input and output definitions unchanged.

```go
type Procedure interface {
	Name() string
}

type Policy struct {
	Timeout     time.Duration
	MaxInFlight int
	MaxAttempts int
	ReplaySafe  bool
}

func WithPolicy(proc Procedure, policy Policy) Option
```

Zero attempts selects one total attempt. Require explicit replay safety for retries, honor Retry-After and keep all attempts within one deadline. Assign retry ownership to just one layer. A lost mutation response does not establish whether the write committed.

## Identity and access

Package identity. Authenticate once at the request boundary. Authorize each operation using the verified subject, tenant and resource. The application continues to own its shared user type and Werks session store.

```go
type Principal struct {
	Subject   string
	Tenant    string
	Issuer    string
	Scopes    []string
	ExpiresAt time.Time
}

type Resource struct {
	Tenant string
	Kind   string
	ID     string
}

type Decision struct {
	Allowed bool
	Reason  string
}

type Authenticator interface {
	Authenticate(ctx context.Context, credential Credential) (Principal, error)
}

type Authorizer interface {
	Authorize(ctx context.Context, p Principal, action string, resource Resource) (Decision, error)
}

func From(ctx context.Context) (Principal, bool)
```

Package wire. Inject providers at construction. Only an explicit allow decision with no error permits a protected operation. Store raw credential material in a short-lived opaque Credential.

```go
func WithAuthenticator(provider identity.Authenticator) Option
func WithAuthorizer(provider identity.Authorizer) Option
```

## Tokens

Package identity. A service that verifies access tokens can operate without issuing them. Keep signing material and refresh credentials outside shared client state. Grant, Requirements and TokenSet are provider-neutral contracts still under review.

```go
type Verifier interface {
	Verify(ctx context.Context, token string, req Requirements) (Principal, error)
}

type Issuer interface {
	Issue(ctx context.Context, grant Grant) (TokenSet, error)
}

type Refresher interface {
	Rotate(ctx context.Context, refreshToken string) (TokenSet, error)
}

type Revoker interface {
	Revoke(ctx context.Context, grantID string) error
}
```

Require atomic refresh rotation and document the maximum revocation delay for open streams. Keep authentication failures separate from permission denials and unavailable providers.

## Persistent records

Package store. A collection is scoped to one application and tenant. Its typed backend owns storage details and atomic revision checks. Revision is an opaque value that changes on every committed write.

```go
type Revision string

type Collection[T any] interface {
	Read(ctx context.Context, key string) (T, Revision, error)
	Create(ctx context.Context, key string, value T) (Revision, error)
	Replace(ctx context.Context, key string, rev Revision, value T) (Revision, error)
	Delete(ctx context.Context, key string, rev Revision) error
}
```

Use these four methods directly on a scoped collection. MySQL, PostgreSQL and SQLite adapters can share database/sql and Werks db.Queryer. Drivers, placeholder syntax and locking behavior stay with each provider. Existing applications can continue to use SQL directly.

## Cache

Package cache. Share the application's Go type with the persistent store. A zero value can be a hit. The boolean distinguishes a miss and the error reports a provider failure.

```go
type Backend[T any] interface {
	Lookup(ctx context.Context, key string) (T, bool, error)
	Put(ctx context.Context, key string, value T, ttl time.Duration) error
	Invalidate(ctx context.Context, key string) error
}

type Cache[T any] struct {
	Backend[T]
	// private fields
}

func New[T any](backend Backend[T]) *Cache[T]
func (c *Cache[T]) Load(ctx context.Context, key string, ttl time.Duration, fetch func(context.Context) (T, error)) (T, error)
```

Use positive lifetimes. Scope keys before sharing work. A failed load must leave the cache empty. Providers that coalesce calls must isolate waiter cancellation and prevent late results from undoing an invalidation.

## Errors and status codes

Package wire. Preserve public Werks RPC errors and field validation details. Keep error classification separate from writing a response. Use the existing Werks registry for framework codes.

```go
type ErrorMapper interface {
	Map(ctx context.Context, err error) *rpc.StatusError
}

func WithErrorMapper(mapper ErrorMapper) Option
```

Return 401 for missing credentials, 403 for a denied action, 429 for a caller quota and 503 for an unavailable service. Preserve the original 426 response when Werks requires a client update. After headers are sent, use the stream's terminal error mechanism.

## Health and logging

Package wire. A failing required check removes an app from rotation. An optional check can mark it degraded. Keep the public liveness probe independent of external services.

```go
func WithLogger(logger *slog.Logger) Option
func WithHealthChecks(livePath, readyPath string) Option
func WithRequiredCheck(name string, check func(context.Context) error) Option
func WithOptionalCheck(name string, check func(context.Context) error) Option

type Status struct {
	Ready         bool
	Degraded      bool
	ObservedAt    time.Time
	ActiveStreams int
	DroppedLogs   uint64
}

func (s *Server) Status() Status
```

Status returns a snapshot without running new checks. Restrict detailed status to authorized operators. Send structured logs through slog and let the configured destination own retention.
