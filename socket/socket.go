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
// SessionValid must be a bounded app-owned revocation lookup that honors ctx.
// Handler owns application messages and must honor ctx cancellation.
type Config struct {
	Protocols       []string
	MaxMessageBytes int64
	MaxConnections  int64
	SessionValid    func(context.Context, *http.Request) bool
	SessionInterval time.Duration
	PrincipalExpiry func(*http.Request) (time.Time, bool)
	Handler         func(context.Context, Conn)
}

// Conn is the message-level WebSocket contract shared by Upgrade and
// Extended CONNECT connections.
type Conn interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	Write(context.Context, websocket.MessageType, []byte) error
	Close(websocket.StatusCode, string) error
	CloseNow() error
	Subprotocol() string
}

// Handler validates a socket configuration and returns an HTTP/1.1 Upgrade
// handler. Same-origin browser handshakes are required. The request must
// already carry a verified, unexpired Wire principal. Each active callback
// counts against MaxConnections until it returns; handlers should read from
// the connection so peer disconnects release their slot promptly.
func Handler(config Config) (http.Handler, error) {
	if config.Handler == nil || config.PrincipalExpiry == nil || config.SessionValid == nil || config.SessionInterval <= 0 || config.MaxMessageBytes <= 0 || config.MaxConnections <= 0 || len(config.Protocols) == 0 {
		return nil, errors.New("socket: identity and session checks, handler, limits, and protocols are required")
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
		if !config.SessionValid(r.Context(), r) {
			http.Error(w, "session revoked", http.StatusUnauthorized)
			return
		}
		if active.Add(1) > config.MaxConnections {
			active.Add(-1)
			http.Error(w, "application socket capacity reached", http.StatusServiceUnavailable)
			return
		}
		defer active.Add(-1)
		var conn Conn
		if r.Method == http.MethodConnect && r.ProtoMajor == 2 && extendedProtocol(r) == "websocket" {
			h2conn, err := acceptExtended(w, r, selected, config.MaxMessageBytes)
			if err != nil {
				return
			}
			// The host server's timeouts would cut off this long request. The
			// session expiry bounds it instead.
			_ = h2conn.controller.SetReadDeadline(expiresAt)
			_ = h2conn.controller.SetWriteDeadline(expiresAt)
			conn = h2conn
		} else {
			if r.Method != http.MethodGet {
				http.Error(w, "HTTP/1.1 WebSocket Upgrade required", http.StatusBadRequest)
				return
			}
			h1conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{selected}, CompressionMode: websocket.CompressionDisabled})
			if err != nil {
				return
			}
			h1conn.SetReadLimit(config.MaxMessageBytes)
			conn = h1conn
		}
		ctx, cancel := context.WithDeadline(r.Context(), expiresAt)
		monitorDone := make(chan struct{})
		go monitorSession(ctx, cancel, config, r, conn, monitorDone)
		defer func() {
			cancel()
			<-monitorDone
			_ = conn.Close(websocket.StatusNormalClosure, "")
		}()
		config.Handler(ctx, conn)
	}), nil
}

func monitorSession(ctx context.Context, cancel context.CancelFunc, config Config, r *http.Request, conn Conn, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(config.SessionInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = conn.CloseNow()
			return
		case <-ticker.C:
			if !config.SessionValid(ctx, r) {
				_ = conn.CloseNow()
				cancel()
				return
			}
		}
	}
}

func extendedProtocol(r *http.Request) string {
	if protocol := r.Header.Get(":protocol"); protocol != "" {
		return protocol
	}
	return r.Header.Get("Protocol")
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
