// Package fragmenthttp keeps representation and URL checks consistent
// across Wire's optional HTML fragment adapters.
package fragmenthttp

import (
	"net/http"
	"net/url"
	"strings"
)

const (
	// HX selects an htmx fragment.
	HX = "HX-Request"
	// Restore asks for a full document on history restoration.
	Restore = "HX-History-Restore-Request"
	// HTMLeX is the opt-in marker supported since HTMLeX 1.3.
	HTMLeX = "HTMLeX-Request"
)

// Marked reports an explicit true marker. Multiple header lines may have
// been combined into one by an intermediary.
func Marked(header http.Header, name string) bool {
	for _, line := range header.Values(name) {
		for part := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.TrimSpace(part), "true") {
				return true
			}
		}
	}
	return false
}

// Vary retains existing cache dimensions, including a wildcard.
func Vary(header http.Header, names ...string) {
	if header == nil {
		return
	}
	var tokens []string
	seen := make(map[string]bool)
	add := func(name string) {
		name = strings.TrimSpace(name)
		key := strings.ToLower(name)
		if name != "" && !seen[key] {
			tokens = append(tokens, name)
			seen[key] = true
		}
	}
	for _, line := range header.Values("Vary") {
		for token := range strings.SplitSeq(line, ",") {
			add(token)
		}
	}
	if seen["*"] {
		header.Set("Vary", "*")
		return
	}
	for _, name := range names {
		add(name)
	}
	header.Set("Vary", strings.Join(tokens, ", "))
}

// Private clears document validators before writing an alternate representation.
func Private(h http.Header) {
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Cache-Control", "private, no-store")
	h.Del("ETag")
	h.Del("Last-Modified")
	h.Del("Content-Length")
}

// Path accepts only application paths, including an optional query. Check
// decoded path separators as well as the literal browser-facing attribute.
func Path(raw string) bool {
	if !strings.HasPrefix(raw, "/") || strings.ContainsAny(raw, "\\#\r\n\t <>\"'") {
		return false
	}
	u, err := url.ParseRequestURI(raw)
	if err != nil || u.IsAbs() || u.Host != "" || u.User != nil || strings.HasPrefix(u.Path, "//") || strings.Contains(u.Path, "\\") {
		return false
	}
	for _, s := range []string{raw, u.Path} {
		for _, r := range s {
			if r < 0x20 || r == 0x7f {
				return false
			}
		}
	}
	return true
}

// ID accepts a CSS identifier that can be used literally after a #.
func ID(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for i, c := range value {
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' {
			continue
		}
		if i == 0 || !(c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
