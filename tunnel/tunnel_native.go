//go:build !js || !wasm

// Package tunnel connects authenticated Werks WebSocket calls to a closed
// set of gRPC services over verified HTTP/2.
package tunnel

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/trace"
)

// Authorizer checks the current grant on every OPEN. The upstream service
// must independently verify the delegation and authorize decoded resources.
type Authorizer func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome

// Delegator mints a short-lived credential bound to the method's configured
// service audience. Its expiration must not exceed the supplied deadline.
type Delegator func(context.Context, identity.Principal, string, time.Time) (string, error)

// Config maps full method names to HTTPS origins and configures tunnel limits.
// MetadataKeys allows application metadata through to the service. Leave it
// empty by default. The reserved fw-build field always passes for build-aware
// peers. Zero limit fields use the Werks defaults. QueueBudget is owned by the
// application and may be shared by bridges belonging to that application;
// create separate budgets to isolate applications. Callbacks must be
// concurrent-safe and respect cancellation.
type Config struct {
	Routes               map[string]string
	MetadataKeys         []string
	TLSConfig            *tls.Config
	MaxMessageBytes      int
	MaxConcurrentStreams int
	MaxStreamQueueBytes  int
	MaxSocketQueueBytes  int
	QueueBudget          *grpcws.QueueBudget
	Authorize            Authorizer
	Delegate             Delegator
}

// Bridge owns one routed Werks proxy and its pooled HTTP/2 transport.
// Construct with New. Drain before shutting down the HTTP listener.
type Bridge struct {
	stopped   atomic.Bool
	proxy     *grpcws.UpstreamProxy
	transport *http.Transport
}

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
		Transport:     delegationTransport{base: base, delegate: cfg.Delegate},
		CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("tunnel: redirects are disabled") },
	}
	bridge := &Bridge{transport: base}
	serverOptions := []grpcws.ServerOption{
		grpcws.WithServerMaxMessageBytes(cfg.MaxMessageBytes),
		grpcws.WithMaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpcws.WithMaxStreamQueueBytes(cfg.MaxStreamQueueBytes),
		grpcws.WithMaxSocketQueueBytes(cfg.MaxSocketQueueBytes),
		grpcws.WithQueueBudget(cfg.QueueBudget),
	}
	proxy := grpcws.NewRoutedUpstreamProxy("", client,
		grpcws.WithProxyRoutes(routes, true),
		grpcws.WithProxyAdmission(bridge.admit(cfg.Authorize, allowed), nil),
		grpcws.WithProxyServerOptions(serverOptions...))
	routed, ok := proxy.(*grpcws.UpstreamProxy)
	if !ok {
		return nil, errors.New("tunnel: routed proxy does not support drain")
	}
	bridge.proxy = routed
	return bridge, nil
}

func (b *Bridge) admit(authorize Authorizer, allowed map[string]bool) grpcws.ProxyAdmission {
	return func(ctx context.Context, call grpcws.ProxyCall) (result error) {
		// OPEN callbacks run outside net/http's recovery boundary.
		defer func() {
			if recover() != nil {
				result = grpcws.NewStatus(grpcws.Unavailable, "authorization unavailable")
			}
		}()
		if b.stopped.Load() {
			return grpcws.NewStatus(grpcws.Unavailable, "server draining")
		}
		p, ok := identity.From(ctx)
		if !ok {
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
			return nil
		}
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
	ctx, cancel := context.WithDeadline(r.Context(), p.ExpiresAt)
	defer cancel()
	b.proxy.ServeHTTP(expiringWriter{w, p.ExpiresAt}, r.WithContext(ctx))
}

// An idle hijacked connection can outlive its request context. Bound its
// blocking read as well as the upstream calls by credential expiry.
type expiringWriter struct {
	http.ResponseWriter
	expires time.Time
}

func (w expiringWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	if err := conn.SetReadDeadline(w.expires); err != nil {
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
}

func (t delegationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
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
