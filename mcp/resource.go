package mcp

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

// ResourceConfig binds one MCP endpoint to its OAuth resource identity and
// browser-origin policy. URL must be a canonical HTTPS URL including the MCP
// path. Origins are exact browser origins without paths. Issuers must be
// trusted HTTPS authorization server URLs. The authenticator must verify
// one exact audience and reject tokens with additional audiences.
type ResourceConfig struct {
	URL                 *url.URL
	ApplicationAudience string
	Issuers             []string
	Origins             []string
	AllowMissingOrigin  bool
}

type protectedResourceMetadata struct {
	Resource             string   `json:"resource"`
	AuthorizationServers []string `json:"authorization_servers"`
}

// protect creates middleware for a dedicated MCP resource server. The
// configured authenticator must reject tokens whose audience is not exactly
// the singleton configured resource URL; identity.Principal exposes only one
// audience string, so a provider must reject dual-audience tokens itself.
func protect(cfg ResourceConfig, s *wire.Server, next http.Handler) (http.Handler, error) {
	if s == nil || next == nil {
		return nil, errors.New("mcp: server and next handler are required")
	}
	if err := validateResourceConfig(cfg); err != nil {
		return nil, err
	}
	endpoint := *cfg.URL
	cfg.URL = &endpoint
	cfg.Issuers = slices.Clone(cfg.Issuers)
	cfg.Origins = slices.Clone(cfg.Origins)
	resourceURL := endpoint.String()
	resourcePath := cfg.URL.EscapedPath()
	metadataPath := "/.well-known/oauth-protected-resource" + resourcePath
	metadata := protectedResourceMetadata{Resource: resourceURL, AuthorizationServers: cfg.Issuers}
	metadataBody, err := json.Marshal(metadata)
	if err != nil {
		return nil, errors.New("mcp: encode resource metadata")
	}
	metadataURL := (&url.URL{Scheme: "https", Host: cfg.URL.Host, Path: metadataPath}).String()
	challenge := `Bearer resource_metadata="` + metadataURL + `"`

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != cfg.URL.Host {
			http.NotFound(w, r)
			return
		}
		w.Header().Add("Vary", "Origin")
		origins := headerValues(r.Header, "Origin")
		if len(origins) > 0 && !originAllowed(cfg, origins) {
			http.Error(w, "origin not allowed", http.StatusForbidden)
			return
		}
		if r.URL.EscapedPath() == metadataPath {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				w.Header().Set("Allow", "GET, HEAD")
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "public, max-age=300")
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(metadataBody)
			}
			return
		}
		if r.URL.EscapedPath() != resourcePath {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Cache-Control", "private, no-store")
		if len(origins) == 0 && !cfg.AllowMissingOrigin {
			http.Error(w, "origin not allowed", http.StatusForbidden)
			return
		}

		fail := func(status int) {
			if status == http.StatusUnauthorized {
				w.Header().Set("WWW-Authenticate", challenge)
			}
			message := "authentication required"
			if status == http.StatusServiceUnavailable {
				message = "authentication unavailable"
			}
			http.Error(w, message, status)
		}
		if len(headerValues(r.Header, "Cookie")) != 0 {
			fail(http.StatusUnauthorized)
			return
		}
		authorization := headerValues(r.Header, "Authorization")
		if len(authorization) != 1 || !validBearer(authorization[0]) {
			fail(http.StatusUnauthorized)
			return
		}
		credential, err := identity.NewCredential(http.Header{"Authorization": authorization})
		if err != nil {
			fail(http.StatusUnauthorized)
			return
		}
		ctx, err := s.Authenticate(r.Context(), credential, resourceURL)
		if err != nil {
			status := http.StatusUnauthorized
			var statusError interface{ HTTPStatus() int }
			if errors.As(err, &statusError) && statusError.HTTPStatus() == http.StatusServiceUnavailable {
				status = http.StatusServiceUnavailable
			}
			fail(status)
			return
		}
		principal, ok := identity.From(ctx)
		if !ok || principal.Audience != resourceURL || !principal.Delegated ||
			!nonempty(principal.Subject, principal.Tenant, principal.ClientID, principal.GrantID, principal.Issuer) || principal.Revision == 0 || !slices.Contains(cfg.Issuers, principal.Issuer) {
			fail(http.StatusUnauthorized)
			return
		}

		clean := r.Clone(ctx)
		for key := range clean.Header {
			if strings.EqualFold(key, "Authorization") || strings.EqualFold(key, "Proxy-Authorization") || strings.EqualFold(key, "Cookie") {
				delete(clean.Header, key)
			}
		}
		next.ServeHTTP(w, clean)
	}), nil
}

func validateResourceConfig(cfg ResourceConfig) error {
	if cfg.URL == nil || cfg.ApplicationAudience == "" || strings.TrimSpace(cfg.ApplicationAudience) != cfg.ApplicationAudience {
		return errors.New("mcp: resource URL and application audience are required")
	}
	u := cfg.URL
	if !canonicalEndpoint(u) {
		return errors.New("mcp: resource URL must be a canonical HTTPS URL with a clean path")
	}
	if cfg.ApplicationAudience == u.String() {
		return errors.New("mcp: application and MCP audiences must differ")
	}
	if len(cfg.Issuers) == 0 {
		return errors.New("mcp: at least one trusted issuer is required")
	}
	seen := make(map[string]struct{}, len(cfg.Issuers))
	for _, issuer := range cfg.Issuers {
		parsed, err := url.Parse(issuer)
		if err != nil || parsed.Scheme != "https" || !canonicalAuthority(parsed.Host) || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" || parsed.RawPath != "" || parsed.Opaque != "" || parsed.String() != issuer {
			return errors.New("mcp: expected a trusted HTTPS issuer URL")
		}
		if _, ok := seen[issuer]; ok {
			return errors.New("mcp: duplicate trusted issuer")
		}
		seen[issuer] = struct{}{}
	}
	seen = make(map[string]struct{}, len(cfg.Origins))
	for _, origin := range cfg.Origins {
		parsed, err := url.Parse(origin)
		if err != nil || parsed.Scheme != "https" || !canonicalAuthority(parsed.Host) || parsed.User != nil || parsed.Path != "" || parsed.RawPath != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" || parsed.Opaque != "" || origin != parsed.Scheme+"://"+parsed.Host || parsed.Host != strings.ToLower(parsed.Host) {
			return errors.New("mcp: origins must be canonical HTTPS origins")
		}
		if _, ok := seen[origin]; ok {
			return errors.New("mcp: duplicate origin")
		}
		seen[origin] = struct{}{}
	}
	return nil
}

// canonicalEndpoint reports whether u is a canonical HTTPS MCP endpoint URL.
// Its authority has a canonical host and optional non-default port, and its
// non-root path contains no escapes or dot segments.
func canonicalEndpoint(u *url.URL) bool {
	if u == nil || u.Scheme != "https" || !canonicalAuthority(u.Host) || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" || u.Opaque != "" || u.RawPath != "" {
		return false
	}
	return u.Path != "" && u.Path != "/" && strings.HasPrefix(u.Path, "/") && path.Clean(u.Path) == u.Path && !strings.HasSuffix(u.Path, "/") && u.EscapedPath() == u.Path
}

func canonicalAuthority(authority string) bool {
	if authority == "" || authority != strings.ToLower(authority) {
		return false
	}
	host := authority
	if strings.HasPrefix(authority, "[") {
		close := strings.IndexByte(authority, ']')
		if close < 0 {
			return false
		}
		host = authority[:close+1]
		rest := authority[close+1:]
		if rest != "" {
			if !strings.HasPrefix(rest, ":") || !canonicalPort(rest[1:]) {
				return false
			}
		}
		ip := net.ParseIP(authority[1:close])
		return ip != nil && ip.To4() == nil && "["+ip.String()+"]" == host
	}
	if strings.ContainsAny(authority, "[]") {
		return false
	}
	if colon := strings.LastIndexByte(authority, ':'); colon >= 0 {
		host = authority[:colon]
		if !canonicalPort(authority[colon+1:]) {
			return false
		}
	}
	if host == "" || strings.HasSuffix(host, ".") {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.To4() != nil && ip.String() == host
	}
	if len(host) > 253 {
		return false
	}
	numericHost := true
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
			if c < '0' || c > '9' {
				numericHost = false
			}
		}
	}
	return !numericHost
}

func canonicalPort(port string) bool {
	if port == "" {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && n > 0 && n <= 65535 && n != 443 && strconv.Itoa(n) == port
}

func originAllowed(cfg ResourceConfig, values []string) bool {
	if len(values) == 0 {
		return cfg.AllowMissingOrigin
	}
	if len(values) != 1 {
		return false
	}
	return slices.Contains(cfg.Origins, values[0])
}

func validBearer(value string) bool {
	if !strings.HasPrefix(value, "Bearer ") {
		return false
	}
	token := strings.TrimRight(strings.TrimPrefix(value, "Bearer "), "=")
	if token == "" || strings.TrimSpace(token) != token {
		return false
	}
	for _, r := range token {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-._~+/", r)) {
			return false
		}
	}
	return true
}

func nonempty(values ...string) bool {
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			return false
		}
	}
	return true
}

func headerValues(header http.Header, name string) []string {
	var values []string
	for key, entries := range header {
		if strings.EqualFold(key, name) {
			values = append(values, entries...)
		}
	}
	return values
}
