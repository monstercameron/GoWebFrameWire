//go:build !js || !wasm

// Package boundary applies host, external-origin, CORS, and browser request
// checks at the outer HTTP boundary. It does not authenticate callers or
// validate WebSocket handshake origins; those remain separate policies.
package boundary

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWire/internal/access"
)

var errConfig = errors.New("boundary: invalid configuration")

// Config defines the public endpoints and proxy trust used by the middleware.
// Hosts are lowercase DNS names or IP literals, optionally with a port.
// PublicOrigins are canonical http(s) origins including a port when non-default.
type Config struct {
	TrustedProxyCIDRs []string
	Hosts             []string
	PublicOrigins     []string
	CORS              *CORSConfig
	// LogClientIP opts in to the resolved client address in Wire access logs.
	// The default records only the validated public origin and trust decision.
	LogClientIP bool
}

// CORSConfig opts into strict credentialed CORS. Wildcard origins are not
// accepted. Methods and headers are explicit allowlists used for preflight.
type CORSConfig struct {
	Origins []string
	Methods []string
	Headers []string
}

// New validates cfg and returns outer HTTP middleware. It resolves peer
// identity with Werks app.ResolvePeer, then checks the resolved host and
// external origin before calling next. Invalid requests receive 400 or 403
// without reading the request body. A supplied Origin must be listed in
// PublicOrigins or the explicit CORS origin list; CORS is separately enabled
// by cfg.CORS. The downstream request carries the verified external Host,
// with forwarding and common proxy identity headers removed. Use app.PeerFrom
// for the client address. RemoteAddr remains the direct socket endpoint.
func New(cfg Config) (func(http.Handler) http.Handler, error) {
	trusted := make([]netip.Prefix, 0, len(cfg.TrustedProxyCIDRs))
	for _, raw := range cfg.TrustedProxyCIDRs {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid trusted proxy CIDR", errConfig)
		}
		trusted = append(trusted, prefix.Masked())
	}
	hosts := make(map[string]struct{}, len(cfg.Hosts))
	for _, raw := range cfg.Hosts {
		host, err := normalizeHost(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: host %q", errConfig, raw)
		}
		hosts[host] = struct{}{}
	}
	if len(hosts) == 0 {
		return nil, fmt.Errorf("%w: at least one host is required", errConfig)
	}
	origins, err := parseOrigins(cfg.PublicOrigins)
	if err != nil || len(origins) == 0 {
		return nil, fmt.Errorf("%w: at least one valid public origin is required", errConfig)
	}
	for origin := range origins {
		u, _ := url.Parse(origin)
		if _, ok := hosts[normalizeURLHost(u)]; !ok {
			return nil, fmt.Errorf("%w: public origin host %q is not allowed", errConfig, u.Host)
		}
	}
	var cors *corsPolicy
	if cfg.CORS != nil {
		cors, err = newCORSPolicy(*cfg.CORS)
		if err != nil {
			return nil, err
		}
	}
	peerMiddleware := app.ResolvePeer(cfg.TrustedProxyCIDRs...)
	return func(next http.Handler) http.Handler {
		if next == nil {
			next = http.NotFoundHandler()
		}
		resolved := peerMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if cors != nil {
				w.Header().Add("Vary", "Origin")
			}
			peer, ok := app.PeerFrom(r.Context())
			if !ok {
				http.Error(w, "request peer unavailable", http.StatusBadRequest)
				return
			}
			if _, ok := hosts[peer.Host]; !ok {
				http.Error(w, "unknown host", http.StatusForbidden)
				return
			}
			externalOrigin, err := canonicalOrigin(peer.Scheme + "://" + peer.Host)
			if err != nil {
				http.Error(w, "invalid external origin", http.StatusForbidden)
				return
			}
			if _, ok := origins[externalOrigin]; !ok {
				http.Error(w, "unknown public origin", http.StatusForbidden)
				return
			}
			ip := ""
			if cfg.LogClientIP && peer.Client.IsValid() && peer.Client.Zone() == "" {
				ip = peer.Client.String()
			}
			ctx := access.Resolved(r.Context(), w, peerSource(r, trusted), externalOrigin, ip)
			r = r.WithContext(ctx)
			if values := r.Header.Values("Origin"); len(values) > 1 || len(values) == 1 && values[0] == "" {
				http.Error(w, "ambiguous origin", http.StatusForbidden)
				return
			}
			if raw := r.Header.Get("Origin"); raw != "" {
				origin, err := canonicalOrigin(raw)
				if err != nil {
					http.Error(w, "invalid origin", http.StatusForbidden)
					return
				}
				_, allowed := origins[origin]
				if cors != nil && cors.allows(origin) {
					allowed = true
				}
				if !allowed {
					http.Error(w, "origin denied", http.StatusForbidden)
					return
				}
				if cors != nil && cors.allows(origin) {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Access-Control-Allow-Credentials", "true")
				}
			}
			if cors != nil && isPreflight(r) {
				cors.preflight(w, r)
				return
			}
			// Downstream authentication and RPC see only the verified peer in
			// context. Keep the original request intact for the outer caller.
			r.Header = r.Header.Clone()
			for key := range r.Header {
				lower := strings.ToLower(key)
				switch lower {
				case "forwarded", "x-real-ip", "x-tenant-id", "x-user-id", "x-auth-request-user", "x-auth-request-email", "x-auth-request-groups":
					delete(r.Header, key)
				default:
					if strings.HasPrefix(lower, "x-forwarded-") {
						delete(r.Header, key)
					}
				}
			}
			r.Host = peer.Host
			next.ServeHTTP(w, r)
		}))
		return resolved
	}, nil
}

// peerSource classifies the direct hop only. Werks owns resolution of the
// forwarded chain and the external host, scheme and address.
func peerSource(r *http.Request, trusted []netip.Prefix) string {
	forwarded := false
	for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
		if len(r.Header.Values(name)) != 0 {
			forwarded = true
			break
		}
	}
	if !forwarded {
		return "direct"
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return "ignored_forwarding"
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return "ignored_forwarding"
	}
	for _, prefix := range trusted {
		if prefix.Contains(addr.Unmap()) {
			return "trusted_proxy"
		}
	}
	return "ignored_forwarding"
}

type corsPolicy struct {
	origins map[string]struct{}
	methods map[string]struct{}
	headers map[string]struct{}
}

func newCORSPolicy(cfg CORSConfig) (*corsPolicy, error) {
	origins, err := parseOrigins(cfg.Origins)
	if err != nil || len(origins) == 0 {
		return nil, fmt.Errorf("%w: CORS needs explicit valid origins", errConfig)
	}
	methods := make(map[string]struct{}, len(cfg.Methods))
	for _, method := range cfg.Methods {
		method = strings.ToUpper(strings.TrimSpace(method))
		if method == "" || strings.ContainsAny(method, " ,\t\r\n") {
			return nil, fmt.Errorf("%w: invalid CORS method", errConfig)
		}
		methods[method] = struct{}{}
	}
	if len(methods) == 0 {
		return nil, fmt.Errorf("%w: CORS needs explicit methods", errConfig)
	}
	headers := make(map[string]struct{}, len(cfg.Headers))
	for _, header := range cfg.Headers {
		header = http.CanonicalHeaderKey(strings.TrimSpace(header))
		if header == "" || strings.ContainsAny(header, " ,\t\r\n") {
			return nil, fmt.Errorf("%w: invalid CORS header", errConfig)
		}
		headers[strings.ToLower(header)] = struct{}{}
	}
	return &corsPolicy{origins: origins, methods: methods, headers: headers}, nil
}

func (p *corsPolicy) allows(origin string) bool { _, ok := p.origins[origin]; return ok }

func (p *corsPolicy) preflight(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Vary", "Access-Control-Request-Method")
	w.Header().Add("Vary", "Access-Control-Request-Headers")
	origin, err := canonicalOrigin(r.Header.Get("Origin"))
	method := strings.ToUpper(strings.TrimSpace(r.Header.Get("Access-Control-Request-Method")))
	if err != nil || !p.allows(origin) {
		http.Error(w, "CORS origin denied", http.StatusForbidden)
		return
	}
	if _, ok := p.methods[method]; !ok {
		http.Error(w, "CORS method denied", http.StatusForbidden)
		return
	}
	requested := strings.Split(r.Header.Get("Access-Control-Request-Headers"), ",")
	for _, header := range requested {
		header = strings.ToLower(strings.TrimSpace(header))
		if header == "" {
			continue
		}
		if _, ok := p.headers[header]; !ok {
			http.Error(w, "CORS header denied", http.StatusForbidden)
			return
		}
	}
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Access-Control-Allow-Credentials", "true")
	w.Header().Set("Access-Control-Allow-Methods", method)
	if raw := r.Header.Get("Access-Control-Request-Headers"); raw != "" {
		w.Header().Set("Access-Control-Allow-Headers", raw)
	}
	w.WriteHeader(http.StatusNoContent)
}

func isPreflight(r *http.Request) bool {
	return r.Method == http.MethodOptions && r.Header.Get("Origin") != "" && r.Header.Get("Access-Control-Request-Method") != ""
}

// CookieProtection returns standard-library cross-origin protection for
// unsafe cookie-authenticated requests, plus a fail-closed check when both
// Origin and Sec-Fetch-Site are absent. Safe methods pass through unchanged.
// Place it inside New so trusted proxy requests use Werks' resolved external
// host for the same-origin check. It does not replace authentication or
// application-level authorization.
func CookieProtection(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	protected := http.NewCrossOriginProtection()
	protectedHandler := protected.Handler(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if safeMethod(r.Method) {
			next.ServeHTTP(w, r)
			return
		}
		if r.Header.Get("Origin") == "" && r.Header.Get("Sec-Fetch-Site") == "" {
			http.Error(w, "request origin evidence required", http.StatusForbidden)
			return
		}
		// Behind a trusted proxy the socket-facing Host may be internal. Werks
		// has already resolved the external Host, so give that verified value
		// to the standard-library same-origin check.
		if peer, ok := app.PeerFrom(r.Context()); ok && peer.Host != "" {
			r = r.Clone(r.Context())
			r.Host = peer.Host
		}
		protectedHandler.ServeHTTP(w, r)
	})
}

func safeMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
}

func parseOrigins(raw []string) (map[string]struct{}, error) {
	out := make(map[string]struct{}, len(raw))
	for _, item := range raw {
		origin, err := canonicalOrigin(item)
		if err != nil {
			return nil, err
		}
		out[origin] = struct{}{}
	}
	return out, nil
}

func canonicalOrigin(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || (u.Path != "" && u.Path != "/") {
		return "", errConfig
	}
	host, err := normalizeHost(u.Host)
	if err != nil {
		return "", err
	}
	port := u.Port()
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		if strings.HasPrefix(host, "[") {
			host = strings.TrimSuffix(host[:strings.LastIndexByte(host, ']')+1], ":"+port)
		} else {
			host = strings.TrimSuffix(host, ":"+port)
		}
	}
	return strings.ToLower(u.Scheme) + "://" + host, nil
}

func normalizeURLHost(u *url.URL) string {
	host, _ := normalizeHost(u.Host)
	port := u.Port()
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		if strings.HasPrefix(host, "[") {
			host = host[:strings.LastIndexByte(host, ']')+1]
		} else {
			host = strings.TrimSuffix(host, ":"+port)
		}
	}
	return host
}

func normalizeHost(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", errConfig
	}
	if strings.HasPrefix(raw, "[") {
		host, port, err := net.SplitHostPort(raw)
		if err != nil { // Bracketed IPv6 without a port is valid.
			if strings.HasSuffix(raw, "]") {
				host = strings.TrimSuffix(strings.TrimPrefix(raw, "["), "]")
			} else {
				return "", errConfig
			}
		} else if port != "" {
			if !validPort(port) {
				return "", errConfig
			}
			if _, err := netip.ParseAddr(host); err != nil {
				return "", errConfig
			}
		}
		a, err := netip.ParseAddr(host)
		if err != nil || !a.Is6() || a.Zone() != "" {
			return "", errConfig
		}
		return strings.ToLower(raw), nil
	}
	host := strings.ToLower(raw)
	if strings.Count(host, ":") > 1 {
		return "", errConfig
	}
	if i := strings.LastIndexByte(host, ':'); i >= 0 {
		port := host[i+1:]
		if port == "" {
			return "", errConfig
		}
		for _, c := range port {
			if c < '0' || c > '9' {
				return "", errConfig
			}
		}
		if !validPort(port) {
			return "", errConfig
		}
		hostname := host[:i]
		if hostname == "" {
			return "", errConfig
		}
		host = hostname + ":" + port
	}
	name := host
	if i := strings.LastIndexByte(host, ':'); i >= 0 {
		name = host[:i]
	}
	if _, err := netip.ParseAddr(name); err == nil {
		return host, nil
	}
	for _, label := range strings.Split(name, ".") {
		if label == "" {
			return "", errConfig
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return "", errConfig
			}
		}
	}
	return host, nil
}

func validPort(port string) bool {
	if port == "" || len(port) > 5 {
		return false
	}
	value := 0
	for _, c := range port {
		if c < '0' || c > '9' {
			return false
		}
		value = value*10 + int(c-'0')
	}
	return value > 0 && value <= 65535
}
