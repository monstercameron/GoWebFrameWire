//go:build !js || !wasm

package render

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

// WithPrivateScope adds a private Werks component-cache scope for a live,
// verified principal. sessionID must be the stable identifier from the
// verified session record, never a cookie or bearer credential. locale and
// build must be the effective values used by the render. Missing scope data
// returns an error so callers cannot accidentally share a private fragment.
func WithPrivateScope(ctx context.Context, sessionID, locale, build string) (context.Context, error) {
	p, ok := identity.From(ctx)
	if !ok || p.Tenant == "" || p.Issuer == "" || p.Subject == "" || p.Revision == 0 {
		return nil, errors.New("live verified render identity is required")
	}
	if !scopeValue(sessionID) || !scopeValue(locale) || !scopeValue(build) {
		return nil, errors.New("session, locale and build scope are required")
	}

	scopes := append([]string(nil), p.Scopes...)
	sort.Strings(scopes)
	values := []string{
		"wire-private-render-v1",
		p.Issuer,
		p.Subject,
		p.Tenant,
		p.ClientID,
		p.Audience,
		p.GrantID,
		sessionID,
		locale,
		build,
	}
	if p.Delegated {
		values = append(values, "delegated")
	} else {
		values = append(values, "direct")
	}
	values = append(values, "revision", uintString(p.Revision), "scope-count", uintString(uint64(len(scopes))))
	values = append(values, scopes...)

	hash := sha256.New()
	var size [binary.MaxVarintLen64]byte
	for _, value := range values {
		n := binary.PutUvarint(size[:], uint64(len(value)))
		_, _ = hash.Write(size[:n]) // hash.Hash.Write never returns an error.
		_, _ = hash.Write([]byte(value))
	}
	scope := "wire-private-" + hex.EncodeToString(hash.Sum(nil))
	return app.WithCacheScope(ctx, scope), nil
}

// SetPrivateHeaders marks a personalized render as non-shareable by HTTP
// caches. Call it before writing the response body.
func SetPrivateHeaders(header http.Header) {
	if header == nil {
		return
	}
	header.Set("Cache-Control", "private, no-store")
}

func scopeValue(value string) bool {
	return value != "" && strings.TrimSpace(value) == value
}

func uintString(value uint64) string {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], value)
	return string(buf[:n])
}
