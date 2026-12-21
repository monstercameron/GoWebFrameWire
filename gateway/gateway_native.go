//go:build !js || !wasm

// Package gateway routes HTTP requests for explicitly configured hosts to
// fixed application origins. It does not inspect procedures or payloads.
// ReverseProxy supports HTTP requests, response trailers, streaming, and
// HTTP/1.1 protocol upgrades and fixed-target CONNECT tunnels. HTTP/2 Extended
// CONNECT is rejected because net/http does not expose a bidirectional stream
// to this handler.
package gateway

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

var errConfig = errors.New("gateway: invalid configuration")

// Gateway owns immutable host routes and tracks requests for graceful drain.
// Its handler is safe for concurrent use. Shutdown stops admission, waits for
// active requests, then cancels remaining requests when ctx expires.
type Gateway struct {
	routes    map[string]http.Handler
	checks    []func(context.Context) error
	resolve   func(http.Handler) http.Handler
	transport *http.Transport
	trusted   []netip.Prefix
	draining  atomic.Bool
	mu        sync.Mutex
	active    map[uint64]context.CancelFunc
	nextID    uint64
	drained   chan struct{}
}

type config struct {
	routes  map[string]Upstream
	trusted []netip.Prefix
}

// Option configures a Gateway.
type Option func(*config) error

// Upstream identifies one fixed application target. Ready must report the
// current readiness without blocking indefinitely. It runs once per admitted
// request and must honor cancellation. Give each app its own Limiter to bound
// concurrent checks and traffic, including the lifetime of upgraded sockets.
type Upstream struct {
	Target  *url.URL
	Ready   func(context.Context) error
	Limiter *rpc.ConcurrencyLimiter
}

// New validates fixed host routes and builds their reverse proxies. At least
// one Upstream is required. Targets must be absolute HTTP(S) origins without
// credentials, query, or fragment.
func New(opts ...Option) (*Gateway, error) {
	cfg := config{routes: make(map[string]Upstream)}
	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("%w: nil option", errConfig)
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	if len(cfg.routes) == 0 {
		return nil, fmt.Errorf("%w: at least one upstream is required", errConfig)
	}
	cidrs := make([]string, len(cfg.trusted))
	for i, prefix := range cfg.trusted {
		cidrs[i] = prefix.String()
	}
	g := &Gateway{
		routes:  make(map[string]http.Handler, len(cfg.routes)),
		trusted: cfg.trusted,
		resolve: app.ResolvePeer(cidrs...),
		active:  make(map[uint64]context.CancelFunc),
		drained: make(chan struct{}),
		// Keep the configured hop direct and leave content negotiation to the client.
		transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     true,
			DisableCompression:    true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		},
	}
	for host, upstream := range cfg.routes {
		if upstream.Ready == nil {
			return nil, fmt.Errorf("%w: host %q requires a readiness check", errConfig, host)
		}
		if err := validateTarget(upstream.Target); err != nil {
			return nil, fmt.Errorf("%w: host %q: %v", errConfig, host, err)
		}
		g.checks = append(g.checks, upstream.Ready)
		target := cloneURL(upstream.Target)
		proxy := &httputil.ReverseProxy{
			Transport: g.transport,
			Rewrite: func(pr *httputil.ProxyRequest) {
				peer, _ := app.PeerFrom(pr.In.Context()) // Checked before routing.
				pr.SetURL(target)
				pr.Out.Host = host
				cleanForwarding(pr.Out.Header)
				pr.Out.Header.Set("X-Forwarded-For", peer.Client.String())
				pr.Out.Header.Set("X-Forwarded-Host", host)
				pr.Out.Header.Set("X-Forwarded-Proto", peer.Scheme)
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
				http.Error(w, "upstream unavailable", http.StatusBadGateway)
			},
		}
		g.routes[host] = upstream.Limiter.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := upstream.Ready(r.Context()); err != nil {
				http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
				return
			}
			if r.Method == http.MethodConnect {
				g.connect(w, r, target, host)
				return
			}
			proxy.ServeHTTP(w, r)
		}))
	}
	return g, nil
}

// connect forwards a CONNECT request over one fixed, configured upstream.
// The caller-provided authority is application data and is never dialed.
// Extended CONNECT over HTTP/2 is rejected because net/http does not expose
// the necessary bidirectional stream to this handler.
func (g *Gateway) connect(w http.ResponseWriter, r *http.Request, target *url.URL, host string) {
	if r.ProtoMajor != 1 {
		http.Error(w, "HTTP/2 CONNECT is not supported by the gateway", http.StatusNotImplemented)
		return
	}
	if r.RequestURI == "" || strings.ContainsAny(r.RequestURI, "\r\n") {
		http.Error(w, "invalid CONNECT authority", http.StatusBadRequest)
		return
	}
	client, clientRW, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "CONNECT unavailable", http.StatusNotImplemented)
		return
	}
	defer client.Close()

	address := target.Host
	if _, _, err := net.SplitHostPort(address); err != nil {
		port := "80"
		if target.Scheme == "https" {
			port = "443"
		}
		address = net.JoinHostPort(strings.Trim(target.Host, "[]"), port)
	}
	upstream, err := (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext(r.Context(), "tcp", address)
	if err != nil {
		writeConnectError(clientRW.Writer, http.StatusBadGateway)
		return
	}
	defer upstream.Close()
	if target.Scheme == "https" {
		secure := tls.Client(upstream, &tls.Config{ServerName: target.Hostname(), MinVersion: tls.VersionTLS12})
		if err := secure.HandshakeContext(r.Context()); err != nil {
			writeConnectError(clientRW.Writer, http.StatusBadGateway)
			return
		}
		upstream = secure
	}
	upstreamWriter := bufio.NewWriter(upstream)
	if _, err := fmt.Fprintf(upstreamWriter, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", r.RequestURI, host); err != nil {
		writeConnectError(clientRW.Writer, http.StatusBadGateway)
		return
	}
	for key, values := range r.Header {
		lower := strings.ToLower(key)
		if isBoundaryHeader(lower) || lower == "connection" || lower == "proxy-connection" || lower == "transfer-encoding" || lower == "content-length" || strings.ContainsAny(key, "\r\n") {
			continue
		}
		for _, value := range values {
			if !strings.ContainsAny(value, "\r\n") {
				_, _ = fmt.Fprintf(upstreamWriter, "%s: %s\r\n", key, value)
			}
		}
	}
	if _, err := io.WriteString(upstreamWriter, "Connection: keep-alive\r\n\r\n"); err != nil || upstreamWriter.Flush() != nil {
		writeConnectError(clientRW.Writer, http.StatusBadGateway)
		return
	}
	upstreamReader := bufio.NewReader(upstream)
	response, err := http.ReadResponse(upstreamReader, r)
	if err != nil || response.StatusCode < 200 || response.StatusCode >= 300 {
		status := http.StatusBadGateway
		if err == nil && response.StatusCode >= 300 {
			status = response.StatusCode
		}
		writeConnectError(clientRW.Writer, status)
		return
	}
	if _, err := io.WriteString(clientRW, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil || clientRW.Flush() != nil {
		return
	}
	copyDone := make(chan struct{}, 2)
	go func() {
		_, _ = io.CopyBuffer(upstream, clientRW.Reader, make([]byte, 32*1024))
		if tcp, ok := upstream.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		copyDone <- struct{}{}
	}()
	go func() {
		_, _ = io.CopyBuffer(client, upstreamReader, make([]byte, 32*1024))
		if tcp, ok := client.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		copyDone <- struct{}{}
	}()
	contextDone := make(chan struct{})
	go func() {
		select {
		case <-r.Context().Done():
			_ = client.Close()
			_ = upstream.Close()
		case <-contextDone:
		}
	}()
	<-copyDone
	_ = client.Close()
	_ = upstream.Close()
	<-copyDone
	close(contextDone)
}

func writeConnectError(w *bufio.Writer, status int) {
	_, _ = fmt.Fprintf(w, "HTTP/1.1 %d %s\r\nConnection: close\r\n\r\n", status, http.StatusText(status))
	_ = w.Flush()
}

// WithUpstream adds a single exact public host and its fixed application
// target. Duplicate normalized hosts are rejected.
func WithUpstream(host string, upstream Upstream) Option {
	return func(cfg *config) error {
		normalized, err := normalizeHost(host)
		if err != nil {
			return fmt.Errorf("%w: host %q", errConfig, host)
		}
		if _, exists := cfg.routes[normalized]; exists {
			return fmt.Errorf("%w: duplicate host %q", errConfig, normalized)
		}
		cfg.routes[normalized] = upstream
		return nil
	}
}

// WithTrustedProxies allows forwarding headers from peers in the listed
// prefixes. Each trusted peer must set X-Forwarded-For and replace untrusted
// host and scheme headers. Werks resolves the forwarded chain right to left.
func WithTrustedProxies(prefixes ...netip.Prefix) Option {
	return func(cfg *config) error {
		for _, prefix := range prefixes {
			if !prefix.IsValid() {
				return fmt.Errorf("%w: invalid trusted proxy prefix", errConfig)
			}
			cfg.trusted = append(cfg.trusted, prefix.Masked())
		}
		return nil
	}
}

// Handler returns the gateway HTTP handler. Unknown hosts and unavailable
// hosts receive 503; malformed or spoofed forwarding headers receive 400.
func (g *Gateway) Handler() http.Handler {
	if g == nil || g.resolve == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "gateway unavailable", http.StatusServiceUnavailable)
		})
	}
	resolved := g.resolve(http.HandlerFunc(g.serve))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.draining.Load() {
			http.Error(w, "gateway unavailable", http.StatusServiceUnavailable)
			return
		}
		peer, err := remoteIP(r.RemoteAddr)
		if err != nil {
			http.Error(w, "invalid peer address", http.StatusBadRequest)
			return
		}
		trusted := prefixContains(g.trusted, peer)
		if !trusted && hasForwardingHeaders(r.Header) {
			http.Error(w, "forwarding headers from untrusted peer", http.StatusBadRequest)
			return
		}
		if chain := r.Header.Get("X-Forwarded-For"); trusted && (chain == "" || strings.Contains(chain, "%")) {
			http.Error(w, "invalid forwarding chain", http.StatusBadRequest)
			return
		}
		resolved.ServeHTTP(w, r)
	})
}

func (g *Gateway) serve(w http.ResponseWriter, r *http.Request) {
	peer, ok := app.PeerFrom(r.Context())
	if !ok || !peer.Client.IsValid() || peer.Client.Zone() != "" {
		http.Error(w, "invalid client address", http.StatusBadRequest)
		return
	}
	publicHost, err := normalizeHost(peer.Host)
	if err != nil {
		http.Error(w, "invalid forwarding headers", http.StatusBadRequest)
		return
	}
	rt := g.routes[publicHost]
	if rt == nil {
		http.Error(w, "unknown host", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	id, ok := g.track(cancel)
	if !ok {
		cancel()
		http.Error(w, "gateway unavailable", http.StatusServiceUnavailable)
		return
	}
	defer g.untrack(id)
	defer cancel()
	rt.ServeHTTP(w, r.WithContext(ctx))
}

// Ready reports whether at least one configured host can serve traffic.
// Supply a bounded context and inexpensive snapshots of dependency health.
// Saturation is transient and does not remove a host from readiness.
func (g *Gateway) Ready(ctx context.Context) error {
	if g == nil || len(g.checks) == 0 {
		return errors.New("gateway: no routes")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	id, ok := g.track(cancel)
	if !ok {
		return errors.New("gateway: draining")
	}
	defer g.untrack(id)
	for _, check := range g.checks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if check(ctx) == nil && !g.draining.Load() {
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("gateway: no ready upstream")
}

// Shutdown marks the gateway draining and waits until all admitted requests
// finish. If ctx expires, it cancels remaining requests and returns ctx.Err.
func (g *Gateway) Shutdown(ctx context.Context) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	g.draining.Store(true)
	empty := len(g.active) == 0
	g.mu.Unlock()
	if g.transport != nil {
		defer g.transport.CloseIdleConnections()
	}
	if empty {
		return nil
	}
	select {
	case <-g.drained:
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		cancels := make([]context.CancelFunc, 0, len(g.active))
		for _, cancel := range g.active {
			cancels = append(cancels, cancel)
		}
		g.mu.Unlock()
		for _, cancel := range cancels {
			cancel()
		}
		return ctx.Err()
	}
}

func (g *Gateway) track(cancel context.CancelFunc) (uint64, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.draining.Load() {
		return 0, false
	}
	g.nextID++
	id := g.nextID
	g.active[id] = cancel
	return id, true
}

func (g *Gateway) untrack(id uint64) {
	g.mu.Lock()
	delete(g.active, id)
	if g.draining.Load() && len(g.active) == 0 {
		close(g.drained)
	}
	g.mu.Unlock()
}

func cleanForwarding(header http.Header) {
	for key := range header {
		lower := strings.ToLower(key)
		if isBoundaryHeader(lower) {
			delete(header, key)
		}
	}
}

func hasForwardingHeaders(header http.Header) bool {
	for key := range header {
		lower := strings.ToLower(key)
		if isBoundaryHeader(lower) {
			return true
		}
	}
	return false
}

func isBoundaryHeader(lower string) bool {
	switch lower {
	case "forwarded", "x-real-ip", "x-user-id", "x-tenant-id", "x-authenticated-user", "x-authenticated-groups", "x-remote-user", "x-remote-groups", "x-remote-email":
		return true
	default:
		return strings.HasPrefix(lower, "x-forwarded-") || strings.HasPrefix(lower, "x-auth-request-")
	}
}

func normalizeHost(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, "\r\n,/@\\%") {
		return "", errors.New("invalid host")
	}
	host, port := raw, ""
	if strings.HasPrefix(raw, "[") {
		end := strings.IndexByte(raw, ']')
		if end < 0 {
			return "", errors.New("invalid bracketed host")
		}
		ip, err := netip.ParseAddr(raw[1:end])
		if err != nil || !ip.Is6() || ip.Zone() != "" {
			return "", errors.New("invalid bracketed host")
		}
		host = "[" + ip.String() + "]"
		suffix := raw[end+1:]
		if suffix != "" {
			if !strings.HasPrefix(suffix, ":") || len(suffix) == 1 {
				return "", errors.New("invalid host port")
			}
			port = suffix[1:]
		}
	} else {
		var hasPort bool
		host, port, hasPort = strings.Cut(raw, ":")
		if hasPort && port == "" {
			return "", errors.New("invalid host port")
		}
		host = strings.ToLower(strings.TrimSuffix(host, "."))
		if len(host) > 253 || host == "" {
			return "", errors.New("invalid DNS host")
		}
		for _, label := range strings.Split(host, ".") {
			if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
				return "", errors.New("invalid DNS host")
			}
			for _, char := range label {
				if (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '-' {
					return "", errors.New("invalid DNS host")
				}
			}
		}
	}
	if port == "" {
		return host, nil
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if len(port) > 5 || err != nil || n == 0 {
		return "", errors.New("invalid host port")
	}
	return host + ":" + strconv.FormatUint(n, 10), nil
}

func validateTarget(target *url.URL) error {
	if target == nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.Opaque != "" || target.User != nil || target.RawQuery != "" || target.ForceQuery || target.Fragment != "" {
		return errors.New("target must be a fixed absolute HTTP(S) origin")
	}
	if _, err := normalizeHost(target.Host); err != nil {
		return errors.New("target has an invalid host or port")
	}
	if target.Path != "" && target.Path != "/" {
		return errors.New("target path prefixes are unsupported")
	}
	return nil
}

func cloneURL(target *url.URL) *url.URL {
	host, _ := normalizeHost(target.Host) // Checked by validateTarget.
	return &url.URL{Scheme: target.Scheme, Host: host}
}

func remoteIP(remote string) (netip.Addr, error) {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		return netip.Addr{}, err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, err
	}
	return ip.Unmap(), nil
}

func prefixContains(prefixes []netip.Prefix, ip netip.Addr) bool {
	for _, prefix := range prefixes {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}
