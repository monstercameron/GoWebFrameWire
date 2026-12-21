//go:build !js || !wasm

// Package socket accepts authenticated application WebSocket connections.
// It is independent from the grpcws tunnel and keeps application framing in
// the handler supplied by the caller.
package socket

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Config describes one ordinary application socket endpoint. Protocols are
// negotiated exactly from the offered list; compression is always disabled.
// Handler owns application messages and must honor ctx cancellation.
type Config struct {
	Protocols       []string
	MaxMessageBytes int64
	MaxConnections  int64
	PrincipalExpiry func(*http.Request) (time.Time, bool)
	Handler         func(context.Context, *websocket.Conn)
}

// Handler validates a socket configuration and returns an HTTP/1.1 Upgrade
// handler. Same-origin browser handshakes are required. The request must
// already carry a verified, unexpired Wire principal. Each active callback
// counts against MaxConnections until it returns; handlers should read from
// the connection so peer disconnects release their slot promptly.
func Handler(config Config) (http.Handler, error) {
	if config.Handler == nil || config.PrincipalExpiry == nil || config.MaxMessageBytes <= 0 || config.MaxConnections <= 0 || len(config.Protocols) == 0 {
		return nil, errors.New("socket: identity callback, handler, message and connection limits, and protocols are required")
	}
	protocols := make(map[string]struct{}, len(config.Protocols))
	for _, protocol := range config.Protocols {
		if !validToken(protocol) {
			return nil, errors.New("socket: invalid subprotocol")
		}
		if _, exists := protocols[protocol]; exists {
			return nil, errors.New("socket: duplicate subprotocol")
		}
		protocols[protocol] = struct{}{}
	}
	var active atomic.Int64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expiresAt, ok := config.PrincipalExpiry(r)
		if !ok || !expiresAt.After(time.Now()) {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		if !sameOrigin(r) {
			http.Error(w, "origin denied", http.StatusForbidden)
			return
		}
		offered := r.Header.Values("Sec-WebSocket-Protocol")
		if len(offered) != 1 {
			http.Error(w, "one subprotocol offer is required", http.StatusBadRequest)
			return
		}
		selected := ""
		for _, offer := range strings.Split(offered[0], ",") {
			candidate := strings.TrimSpace(offer)
			if _, supported := protocols[candidate]; supported {
				selected = candidate
				break
			}
		}
		if selected == "" {
			http.Error(w, "unsupported subprotocol", http.StatusBadRequest)
			return
		}
		if active.Add(1) > config.MaxConnections {
			active.Add(-1)
			http.Error(w, "application socket capacity reached", http.StatusServiceUnavailable)
			return
		}
		defer active.Add(-1)
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{selected}, CompressionMode: websocket.CompressionDisabled})
		if err != nil {
			return
		}
		conn.SetReadLimit(config.MaxMessageBytes)
		ctx, cancel := context.WithDeadline(r.Context(), expiresAt)
		defer func() {
			cancel()
			_ = conn.Close(websocket.StatusNormalClosure, "")
		}()
		config.Handler(ctx, conn)
	}), nil
}

func sameOrigin(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	if len(origins) != 1 || r.Host == "" {
		return false
	}
	origin := origins[0]
	if origin == "null" || strings.ContainsAny(origin, "@?#\\\r\n") {
		return false
	}
	prefix := "http://"
	if r.TLS != nil {
		prefix = "https://"
	}
	return strings.EqualFold(origin, prefix+r.Host)
}

func validToken(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r <= 0x20 || r >= 0x7f || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r) {
			return false
		}
	}
	return true
}
