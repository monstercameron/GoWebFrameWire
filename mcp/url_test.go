package mcp

import (
	"net/url"
	"testing"
)

func FuzzCanonicalEndpoint(f *testing.F) {
	for _, seed := range []string{"https://mcp.example.test/mcp", "https://[2001:db8::1]/mcp", "https://example.test:443/mcp", "https://example.test/a/../mcp", ""} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 4096 {
			t.Skip()
		}
		u, err := parseApprovalPageBase(raw)
		if err != nil {
			return
		}
		if u.String() != raw {
			t.Fatalf("accepted noncanonical endpoint %q as %q", raw, u.String())
		}
	})
}

func TestCanonicalEndpoint(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want bool
	}{
		{name: "canonical DNS", url: "https://mcp.example.test/mcp", want: true},
		{name: "canonical IPv4", url: "https://192.0.2.10/mcp", want: true},
		{name: "canonical IPv6", url: "https://[2001:db8::1]/mcp", want: true},
		{name: "non-default port", url: "https://mcp.example.test:8443/mcp", want: true},
		{name: "IPv6 non-default port", url: "https://[2001:db8::1]:8443/mcp", want: true},
		{name: "default port", url: "https://mcp.example.test:443/mcp"},
		{name: "zero port", url: "https://mcp.example.test:0/mcp"},
		{name: "leading zero port", url: "https://mcp.example.test:0443/mcp"},
		{name: "empty port", url: "https://mcp.example.test:/mcp"},
		{name: "overflow port", url: "https://mcp.example.test:65536/mcp"},
		{name: "bad DNS label", url: "https://-mcp.example.test/mcp"},
		{name: "invalid IPv4", url: "https://999.999.999.999/mcp"},
		{name: "numeric host", url: "https://123/mcp"},
		{name: "trailing dot", url: "https://mcp.example.test./mcp"},
		{name: "noncanonical IPv6", url: "https://[2001:0db8::1]/mcp"},
		{name: "root path", url: "https://mcp.example.test/"},
		{name: "trailing slash", url: "https://mcp.example.test/mcp/"},
		{name: "dot segment", url: "https://mcp.example.test/a/../mcp"},
		{name: "escaped path", url: "https://mcp.example.test/a%2Fb"},
		{name: "query", url: "https://mcp.example.test/mcp?x=1"},
		{name: "fragment", url: "https://mcp.example.test/mcp#part"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := url.Parse(tt.url)
			if err != nil {
				if tt.want {
					t.Fatalf("url.Parse(%q): %v", tt.url, err)
				}
				return
			}
			if got := canonicalEndpoint(u); got != tt.want {
				t.Errorf("canonicalEndpoint(%q) = %v, want %v", tt.url, got, tt.want)
			}
		})
	}
}

func TestParseApprovalPageBaseRejectsNoncanonicalScheme(t *testing.T) {
	if _, err := parseApprovalPageBase("hTtps://mcp.example.test/mcp"); err == nil {
		t.Fatal("parseApprovalPageBase accepted a mixed-case scheme")
	}
}

func TestCanonicalOrigins(t *testing.T) {
	tests := []struct {
		name   string
		origin string
		want   bool
	}{
		{name: "canonical DNS", origin: "https://app.example.test", want: true},
		{name: "canonical IPv4", origin: "https://192.0.2.20", want: true},
		{name: "canonical IPv6", origin: "https://[2001:db8::2]", want: true},
		{name: "non-default port", origin: "https://app.example.test:8443", want: true},
		{name: "default port", origin: "https://app.example.test:443"},
		{name: "zero port", origin: "https://app.example.test:0"},
		{name: "leading zero port", origin: "https://app.example.test:0443"},
		{name: "empty port", origin: "https://app.example.test:"},
		{name: "overflow port", origin: "https://app.example.test:65536"},
		{name: "path", origin: "https://app.example.test/"},
		{name: "query", origin: "https://app.example.test?x=1"},
		{name: "fragment", origin: "https://app.example.test#part"},
		{name: "invalid host", origin: "https://-app.example.test"},
		{name: "invalid IPv4", origin: "https://999.999.999.999"},
		{name: "noncanonical IPv6", origin: "https://[2001:0db8::2]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := ResourceConfig{
				URL:                 mustParseURL(t, "https://mcp.example.test/mcp"),
				ApplicationAudience: "web-app",
				Issuers:             []string{"https://auth.example.test"},
				Origins:             []string{tt.origin},
			}
			got := validateResourceConfig(cfg) == nil
			if got != tt.want {
				t.Errorf("validateResourceConfig origin %q accepted = %v, want %v", tt.origin, got, tt.want)
			}
		})
	}
}

func mustParseURL(t *testing.T, value string) *url.URL {
	t.Helper()
	u, err := url.Parse(value)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", value, err)
	}
	return u
}
