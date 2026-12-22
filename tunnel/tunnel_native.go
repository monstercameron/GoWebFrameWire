//go:build !js || !wasm

// Package tunnel connects authenticated Werks WebSocket calls to a closed
// set of gRPC services over verified HTTP/2.
package tunnel

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/access"
	"github.com/monstercameron/GoWebFrameWire/trace"
)

// Authorizer checks the current grant on every OPEN. The upstream service
// must independently verify the delegation and authorize decoded resources.
type Authorizer func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome

// Delegator mints a short-lived credential bound to the method's configured
// service audience. Its expiration must not exceed the supplied deadline.
type Delegator func(context.Context, identity.Principal, string, time.Time) (string, error)

// Rechecker decides whether the next queued message of an admitted call may
// still be delivered. It receives the connection's principal and the full
// method. The context carries the call's deadline and incoming metadata.
type Rechecker func(context.Context, identity.Principal, string) identity.Outcome

// Config maps full method names to HTTPS origins and configures tunnel limits.
// MetadataKeys allows application metadata through to the service. Leave it
// empty by default. The reserved fw-build field always passes for build-aware
// peers. Zero limit fields use the Werks defaults. QueueBudget is owned by the
// application and may be shared by bridges belonging to that application;
// create separate budgets to isolate applications. Callbacks must be
// concurrent-safe and respect cancellation. Verified principals must have a
// stable GrantID and Revision for session revocation. Logger receives redacted
// per-OPEN outcomes; nil uses slog.Default. Recheck, when set, runs before each
// message reaches the caller and must finish within one second. Any outcome
// other than Allow ends that call only, with PermissionDenied, and discards its
// queued messages; other calls on the connection continue. Without it, an
// admitted call stops on session revocation or expiry but not on a narrower
// policy change.
//
// Routes maps full method names to HTTPS service origins. Each open call holds
// a write buffer as large as the HTTP/2 frame limit that service advertises, up
// to 512 KiB. A net/http service advertises 1 MiB unless its
// HTTP2Config.MaxReadFrameSize is lower, so set 16 KiB there for many
// long-lived calls. grpc-go services already do.
//
// The queue limits count each message's 5-byte gRPC header, and
// MaxMessageBytes does not. Set MaxStreamQueueBytes to at least
// MaxMessageBytes+5, or a message of the maximum size is refused with
// ResourceExhausted.
type Config struct {
	Routes               map[string]string
	AllowedOrigins       []string
	MetadataKeys         []string
	TLSConfig            *tls.Config
	MaxMessageBytes      int
	MaxConcurrentStreams int
	MaxStreamQueueBytes  int
	MaxSocketQueueBytes  int
	QueueBudget          *grpcws.QueueBudget
	// CallTimeouts bounds the total time of each call to a routed method, from
	// its admission. The caller may set a shorter deadline. A method without an
	// entry has no limit of its own; leave long-lived streams out.
	CallTimeouts map[string]time.Duration
	// StreamIdleTimeout ends a call that has carried no message bytes in either
	// direction for this long. Zero disables it. A service that sends rarely
	// must send heartbeats more often than this.
	StreamIdleTimeout time.Duration
	// SocketIdleTimeout closes a socket that has had no open call for this
	// long. Pings do not count as use. Zero disables it.
	SocketIdleTimeout time.Duration
	Authorize         Authorizer
	Recheck           Rechecker
	Delegate          Delegator
	Logger            *slog.Logger
}

// Bridge owns one routed Werks proxy and its pooled HTTP/2 transport.
// Construct with New. Drain before shutting down the HTTP listener.
type Bridge struct {
	stopped   atomic.Bool
	proxy     *grpcws.UpstreamProxy
	transport *http.Transport
	logger    *slog.Logger
	recheck   Rechecker
	routed    map[string]string
	idle      time.Duration
	mu        sync.Mutex
	sockets   map[grantKey]map[*trackedConn]struct{}
	cancels   map[grantKey]map[*cancelRegistration]struct{}
	revoked   map[grantKey]struct{}
	inflight  map[grantKey]int
}

type grantKey struct {
	id       string
	revision uint64
}

type cancelRegistration struct {
	mu        sync.Mutex
	active    bool
	terminate func()
}

func (r *cancelRegistration) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.active {
		return
	}
	r.active = false
	r.terminate()
}

func (r *cancelRegistration) close() {
	r.mu.Lock()
	r.active = false
	r.mu.Unlock()
}

type connectionKey struct{}

// New validates and snapshots the route table. No fallback target is used.
func New(cfg Config) (*Bridge, error) {
	if cfg.Authorize == nil || cfg.Delegate == nil || len(cfg.Routes) == 0 {
		return nil, errors.New("tunnel: routes, authorizer and delegator are required")
	}
	routes := make(map[string]string, len(cfg.Routes))
	for method, raw := range cfg.Routes {
		if !validMethod(method) {
			return nil, errors.New("tunnel: invalid method route")
		}
		u, err := url.Parse(raw)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || (u.Path != "" && u.Path != "/") || u.RawPath != "" || strings.Contains(raw, "#") {
			return nil, errors.New("tunnel: route must be an HTTPS origin")
		}
		routes[method] = "https://" + u.Host
	}
	callTimeouts := make(map[string]time.Duration, len(cfg.CallTimeouts))
	for method, d := range cfg.CallTimeouts {
		if _, ok := routes[method]; !ok || d <= 0 {
			return nil, errors.New("tunnel: call timeouts must be positive and name routed methods")
		}
		callTimeouts[method] = d
	}
	if cfg.StreamIdleTimeout < 0 || cfg.SocketIdleTimeout < 0 {
		return nil, errors.New("tunnel: idle timeouts must not be negative")
	}
	// Wasm clients automatically include their build. The service may use
	// it for compatibility checks only, never as a credential.
	allowed := map[string]bool{grpcws.MetadataFWBuild: true}
	for _, key := range cfg.MetadataKeys {
		key = strings.ToLower(key)
		if !validMetadataKey(key) || blockedMetadataKey(key) {
			return nil, errors.New("tunnel: invalid or protected metadata key")
		}
		allowed[key] = true
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.TLSConfig != nil {
		tlsConfig = cfg.TLSConfig.Clone()
		if tlsConfig.InsecureSkipVerify || tlsConfig.ServerName != "" || (tlsConfig.MaxVersion != 0 && tlsConfig.MaxVersion < tls.VersionTLS12) {
			return nil, errors.New("tunnel: require TLS 1.2 or newer and verify each route's hostname")
		}
		tlsConfig.MinVersion = max(tls.VersionTLS12, tlsConfig.MinVersion)
	}
	var protocols http.Protocols
	protocols.SetHTTP2(true)
	base := &http.Transport{TLSClientConfig: tlsConfig, Protocols: &protocols, DisableCompression: true, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second}
	client := &http.Client{
		Transport:     delegationTransport{base: base, delegate: cfg.Delegate, timeouts: callTimeouts, idle: cfg.StreamIdleTimeout},
		CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("tunnel: redirects are disabled") },
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	bridge := &Bridge{
		transport: base, logger: logger, recheck: cfg.Recheck, routed: routes, idle: cfg.SocketIdleTimeout, sockets: make(map[grantKey]map[*trackedConn]struct{}),
		cancels: make(map[grantKey]map[*cancelRegistration]struct{}), revoked: make(map[grantKey]struct{}),
		inflight: make(map[grantKey]int),
	}
	serverOptions := []grpcws.ServerOption{
		grpcws.WithAllowedOrigins(cfg.AllowedOrigins...),
		grpcws.WithServerMaxMessageBytes(cfg.MaxMessageBytes),
		grpcws.WithMaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpcws.WithMaxStreamQueueBytes(cfg.MaxStreamQueueBytes),
		grpcws.WithMaxSocketQueueBytes(cfg.MaxSocketQueueBytes),
		grpcws.WithQueueBudget(cfg.QueueBudget),
	}
	proxy := grpcws.NewRoutedUpstreamProxy("", client,
		grpcws.WithProxyRoutes(routes, true),
		grpcws.WithProxyAdmission(bridge.admit(cfg.Authorize, allowed), bridge.complete),
		grpcws.WithProxyServerOptions(append(serverOptions,
			grpcws.WithDeliveryCheck(bridge.deliveryCheck, time.Second))...))
	routed, ok := proxy.(*grpcws.UpstreamProxy)
	if !ok {
		return nil, errors.New("tunnel: routed proxy does not support drain")
	}
	bridge.proxy = routed
	return bridge, nil
}

func (b *Bridge) deliveryCheck(ctx context.Context, info *grpcws.StreamInfo) (result error) {
	// Delivery callbacks run outside net/http's recovery boundary.
	defer func() {
		if recover() != nil {
			result = grpcws.NewStatus(grpcws.Unavailable, "authorization unavailable")
		}
	}()
	p, ok := identity.From(ctx)
	if !ok {
		return grpcws.NewStatus(grpcws.Unauthenticated, "verified identity required")
	}
	key := grantKey{id: p.GrantID, revision: p.Revision}
	b.mu.Lock()
	_, revoked := b.revoked[key]
	b.mu.Unlock()
	if revoked {
		return grpcws.NewStatus(grpcws.PermissionDenied, "session revoked")
	}
	if b.recheck == nil {
		return nil
	}
	return b.recheck(ctx, p, info.FullMethod).Err()
}

func (b *Bridge) admit(authorize Authorizer, allowed map[string]bool) grpcws.ProxyAdmission {
	return func(ctx context.Context, call grpcws.ProxyCall) (result error) {
		idle, _ := ctx.Value(socketIdleKey{}).(*socketIdle)
		if !idle.begin() {
			return grpcws.NewStatus(grpcws.Unavailable, "connection idle timeout")
		}
		// OPEN callbacks run outside net/http's recovery boundary.
		defer func() {
			if recover() != nil {
				result = grpcws.NewStatus(grpcws.Unavailable, "authorization unavailable")
			}
		}()
		connectionID, _ := ctx.Value(connectionKey{}).(string)
		requestID := app.RequestIDFromContext(ctx)
		if b.stopped.Load() {
			b.logger.LogAttrs(ctx, slog.LevelInfo, "tunnel call rejected", slog.String("request_id", safeRequestID(requestID)), slog.String("connection_id", connectionID), slog.String("method", call.FullMethod), slog.String("outcome", "draining"))
			return grpcws.NewStatus(grpcws.Unavailable, "server draining")
		}
		p, ok := identity.From(ctx)
		if !ok {
			b.logger.LogAttrs(ctx, slog.LevelInfo, "tunnel call rejected", slog.String("request_id", safeRequestID(requestID)), slog.String("connection_id", connectionID), slog.String("method", call.FullMethod), slog.String("outcome", "unauthenticated"))
			return grpcws.NewStatus(grpcws.Unauthenticated, "verified identity required")
		}
		// Werks hands admission a copy and sends the original metadata. Reject
		// the whole OPEN when any field cannot be forwarded unchanged.
		for key, values := range call.Metadata {
			if !allowed[key] || key == grpcws.MetadataFWBuild && (len(values) != 1 || len(values[0]) > 128) {
				return grpcws.NewStatus(grpcws.PermissionDenied, "metadata is not allowed")
			}
			for _, v := range values {
				if !validMetadataValue(v) {
					return grpcws.NewStatus(grpcws.InvalidArgument, "invalid metadata value")
				}
			}
		}
		err := authorize(ctx, p, call.FullMethod, call.Metadata).Err()
		if err == nil {
			b.logger.LogAttrs(ctx, slog.LevelInfo, "tunnel call admitted", slog.String("request_id", safeRequestID(requestID)), slog.String("connection_id", connectionID), slog.String("method", call.FullMethod), slog.String("outcome", "admitted"))
			return nil
		}
		b.logger.LogAttrs(ctx, slog.LevelInfo, "tunnel call rejected", slog.String("request_id", safeRequestID(requestID)), slog.String("connection_id", connectionID), slog.String("method", call.FullMethod), slog.String("outcome", "denied"))
		var status interface{ HTTPStatus() int }
		if errors.As(err, &status) {
			switch status.HTTPStatus() {
			case http.StatusForbidden:
				return grpcws.NewStatus(grpcws.PermissionDenied, "access denied")
			case http.StatusUnauthorized:
				return grpcws.NewStatus(grpcws.Unauthenticated, "authentication required")
			}
		}
		return grpcws.NewStatus(grpcws.Unavailable, "authorization unavailable")
	}
}

func (b *Bridge) complete(ctx context.Context, call grpcws.ProxyCall, result grpcws.ProxyResult) {
	// Werks completes every call, but admits only calls to a routed method.
	if _, admitted := b.routed[call.FullMethod]; admitted {
		idle, _ := ctx.Value(socketIdleKey{}).(*socketIdle)
		idle.end()
	}
	connectionID, _ := ctx.Value(connectionKey{}).(string)
	b.logger.LogAttrs(ctx, slog.LevelInfo, "tunnel call complete",
		slog.String("request_id", safeRequestID(app.RequestIDFromContext(ctx))),
		slog.String("connection_id", connectionID),
		slog.String("method", call.FullMethod),
		slog.Int("status", int(result.Code)))
}

func safeRequestID(id string) string {
	if !access.SafeRequestID(id) {
		return ""
	}
	return id
}

// ServeHTTP requires a live verified principal and an explicit protocol offer.
// Werks validates the selected subprotocol and same-origin browser handshake.
func (b *Bridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if b == nil || b.proxy == nil || b.stopped.Load() {
		http.Error(w, "unavailable", 503)
		return
	}
	p, ok := identity.From(r.Context())
	if !ok {
		http.Error(w, "authentication required", 401)
		return
	}
	if p.GrantID == "" {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	key := grantKey{id: p.GrantID, revision: p.Revision}
	b.mu.Lock()
	_, revoked := b.revoked[key]
	if !revoked {
		b.inflight[key]++
	}
	b.mu.Unlock()
	if revoked {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	defer b.release(key)
	raw := r.Header.Get("Origin")
	origin, err := url.Parse(raw)
	if len(r.Header.Values("Origin")) != 1 || strings.TrimSpace(raw) == "" || err != nil || origin.User != nil || origin.Path != "" || origin.RawQuery != "" || origin.ForceQuery || strings.Contains(raw, "#") {
		http.Error(w, "invalid origin", 403)
		return
	}
	if len(r.Header.Values("Sec-WebSocket-Protocol")) != 1 || strings.TrimSpace(r.Header.Get("Sec-WebSocket-Protocol")) == "" {
		http.Error(w, "subprotocol required", 400)
		return
	}
	sessionCtx, deadlineCancel := context.WithDeadline(r.Context(), p.ExpiresAt)
	defer deadlineCancel()
	ctx, cancel := context.WithCancel(sessionCtx)
	defer cancel()
	controller := http.NewResponseController(w)
	if r.Method == http.MethodConnect {
		// An HTTP/2 tunnel is one long request, so the host server's ReadTimeout
		// and WriteTimeout would cut it off. The session expiry bounds it instead.
		// Set this before registering, so it cannot undo a revocation's deadline.
		// Writers without deadline support keep the server's own limits.
		_ = controller.SetReadDeadline(p.ExpiresAt)
		_ = controller.SetWriteDeadline(p.ExpiresAt)
	}
	registration := &cancelRegistration{active: true, terminate: func() {
		cancel()
		_ = r.Body.Close()
		_ = controller.SetReadDeadline(time.Now())
		_ = controller.SetWriteDeadline(time.Now())
	}}
	stopExpiry := context.AfterFunc(sessionCtx, registration.stop)
	defer func() {
		stopExpiry()
		registration.close()
	}()
	b.mu.Lock()
	if _, revoked := b.revoked[key]; revoked {
		b.mu.Unlock()
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	if b.cancels[key] == nil {
		b.cancels[key] = make(map[*cancelRegistration]struct{})
	}
	b.cancels[key][registration] = struct{}{}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.cancels[key], registration)
		if len(b.cancels[key]) == 0 {
			delete(b.cancels, key)
		}
		b.mu.Unlock()
	}()
	connectionID, err := opaqueID()
	if err != nil {
		http.Error(w, "unavailable", http.StatusInternalServerError)
		return
	}
	ctx = context.WithValue(ctx, connectionKey{}, connectionID)
	if b.idle > 0 {
		idle := newSocketIdle(b.idle, registration.stop)
		defer idle.stop()
		ctx = context.WithValue(ctx, socketIdleKey{}, idle)
	}
	w = expiringWriter{ResponseWriter: trackingWriter{ResponseWriter: w, bridge: b, key: key}, expires: p.ExpiresAt}
	b.proxy.ServeHTTP(w, r.WithContext(ctx))
}

// RevokeSession closes every active tunnel for one grant revision. Call it
// after the authoritative session store commits logout or credential rotation.
// New revisions use distinct sockets and remain connected.
func (b *Bridge) RevokeSession(grantID string, revision uint64) {
	if b == nil || grantID == "" {
		return
	}
	key := grantKey{id: grantID, revision: revision}
	b.mu.Lock()
	b.revoked[key] = struct{}{}
	sockets := make([]*trackedConn, 0, len(b.sockets[key]))
	for conn := range b.sockets[key] {
		sockets = append(sockets, conn)
	}
	cancels := make([]*cancelRegistration, 0, len(b.cancels[key]))
	for registration := range b.cancels[key] {
		cancels = append(cancels, registration)
	}
	delete(b.sockets, key)
	if b.inflight[key] == 0 {
		delete(b.revoked, key)
	}
	b.mu.Unlock()
	for _, registration := range cancels {
		registration.stop()
	}
	for _, conn := range sockets {
		_ = conn.Close()
	}
}

func (b *Bridge) release(key grantKey) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inflight[key]--
	if b.inflight[key] == 0 {
		delete(b.inflight, key)
		delete(b.revoked, key)
	}
}

func opaqueID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

type trackingWriter struct {
	http.ResponseWriter
	bridge *Bridge
	key    grantKey
}

func (w trackingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w trackingWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	tracked := &trackedConn{Conn: conn, bridge: w.bridge, key: w.key}
	w.bridge.mu.Lock()
	if _, revoked := w.bridge.revoked[w.key]; revoked {
		w.bridge.mu.Unlock()
		_ = tracked.Close()
		return nil, nil, net.ErrClosed
	}
	if w.bridge.sockets[w.key] == nil {
		w.bridge.sockets[w.key] = make(map[*trackedConn]struct{})
	}
	w.bridge.sockets[w.key][tracked] = struct{}{}
	w.bridge.mu.Unlock()
	return tracked, rw, nil
}

type trackedConn struct {
	net.Conn
	bridge *Bridge
	key    grantKey
	once   sync.Once
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.bridge.mu.Lock()
		delete(c.bridge.sockets[c.key], c)
		if len(c.bridge.sockets[c.key]) == 0 {
			delete(c.bridge.sockets, c.key)
		}
		c.bridge.mu.Unlock()
	})
	return err
}

// An idle hijacked connection can outlive its request context. Bound its
// blocking read as well as the upstream calls by credential expiry.
type expiringWriter struct {
	http.ResponseWriter
	expires time.Time
}

func (w expiringWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w expiringWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	if err := conn.SetDeadline(w.expires); err != nil {
		return nil, nil, errors.Join(err, conn.Close())
	}
	return conn, rw, nil
}

// BeginDrain refuses new upgrades and calls without interrupting active work.
// Follow it with Drain to join handlers and release resources.
func (b *Bridge) BeginDrain() { b.stopped.Store(true) }

// Drain stops new upgrades and OPENs and waits for Werks to join its workers.
func (b *Bridge) Drain(ctx context.Context) error {
	if b == nil || b.proxy == nil {
		return nil
	}
	b.BeginDrain()
	defer b.transport.CloseIdleConnections()
	return b.proxy.Drain(ctx)
}

type delegationTransport struct {
	base     http.RoundTripper
	delegate Delegator
	timeouts map[string]time.Duration
	idle     time.Duration
}

func (t delegationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	total := t.timeouts[req.URL.Path]
	if total <= 0 && t.idle <= 0 {
		return t.roundTrip(req)
	}
	ctx, limits := newCallLimits(req.Context(), total, t.idle)
	limited := req.WithContext(ctx)
	if req.Body != nil {
		limited.Body = activeBody{ReadCloser: req.Body, limits: limits}
	}
	resp, err := t.roundTrip(limited)
	if err != nil {
		err = limitError(ctx, err)
		limits.stop()
		return nil, err
	}
	limitResponse(ctx, resp, limits)
	return resp, nil
}

func (t delegationTransport) roundTrip(req *http.Request) (*http.Response, error) {
	principal, ok := identity.From(req.Context())
	if !ok {
		return nil, errors.New("tunnel: expired identity")
	}
	// Each OPEN carries its own parent. Never inherit the socket's trace.
	ctx, _ := trace.Start(req.Context(), req.Header, false)
	deadline, ok := ctx.Deadline()
	if !ok || principal.ExpiresAt.Before(deadline) {
		deadline = principal.ExpiresAt
	}
	if total := t.timeouts[req.URL.Path]; total > 0 {
		if limit := time.Now().Add(total); limit.Before(deadline) {
			deadline = limit
		}
	}
	token, err := t.credential(ctx, principal, req.URL.Path, deadline)
	if err != nil || !validBearer(token) {
		return nil, errors.New("tunnel: service delegation failed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !time.Now().Before(deadline) {
		return nil, context.DeadlineExceeded
	}
	out := req.Clone(ctx)
	out.Header.Del("Cookie")
	out.Header.Set("Authorization", "Bearer "+token)
	child, err := trace.InjectHTTP(ctx, out.Header)
	if err != nil {
		return nil, err
	}
	resp, err := t.base.RoundTrip(out.WithContext(child))
	if err != nil {
		return nil, err
	}
	if err := checkResponse(resp); err != nil {
		return nil, errors.Join(err, resp.Body.Close())
	}
	return resp, nil
}

func (t delegationTransport) credential(ctx context.Context, p identity.Principal, method string, deadline time.Time) (token string, err error) {
	defer func() {
		if recover() != nil {
			token = ""
			err = errors.New("tunnel: service delegation failed")
		}
	}()
	return t.delegate(ctx, p, method, deadline)
}

func validMethod(method string) bool {
	if !strings.HasPrefix(method, "/") {
		return false
	}
	service, name, ok := strings.Cut(method[1:], "/")
	if !ok || strings.Contains(name, ".") {
		return false
	}
	for _, part := range append(strings.Split(service, "."), name) {
		if part == "" || (part[0] >= '0' && part[0] <= '9') {
			return false
		}
		for _, r := range part {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_') {
				return false
			}
		}
	}
	return true
}

func validMetadataKey(key string) bool {
	if key == "" {
		return false
	}
	for _, r := range key {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}

func validMetadataValue(value string) bool {
	for _, r := range value {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func blockedMetadataKey(key string) bool {
	switch key {
	case grpcws.MetadataFWReloadRequired, "host", "forwarded", "connection", "te", "trailer", "transfer-encoding", "upgrade", "origin", "baggage", "tracestate", "authorization", "cookie", "set-cookie", "proxy-authorization", "proxy-authenticate", "x-real-ip", "x-api-key":
		return true
	}
	for _, prefix := range []string{"grpc-", "content-", "sec-", "x-fw-", "x-forwarded-", "x-identity-", "x-auth-", "x-user-", "x-tenant-"} {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func validBearer(token string) bool {
	raw := strings.TrimRight(token, "=")
	if raw == "" {
		return false
	}
	for _, c := range raw {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("-._~+/", c)) {
			return false
		}
	}
	return true
}
