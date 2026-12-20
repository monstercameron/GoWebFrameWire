//go:build !js || !wasm

// Package rollout applies a bounded build compatibility window through Werks' public HTTP and grpcws hooks.
package rollout

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

// Window describes the current build and the deadline through which legacy and
// explicitly tolerated builds remain valid. Recreate it during rollback with
// the rolled-back build as current and the newer build in tolerated.
type Window struct {
	current     string
	tolerated   map[string]struct{}
	graceEndsAt time.Time
}

const buildHeader = "X-FW-Build"

// ErrInvalidCurrentBuild reports an empty or invalid current build identifier.
var ErrInvalidCurrentBuild = errors.New("invalid current build")

// New creates a build window. The current build must be a non-empty printable
// header value. Empty tolerated identifiers are ignored. Builds listed in
// tolerated are accepted only before graceEndsAt; missing builds share that
// deadline on HTTP requests and grpcws OPEN calls.
func New(current string, graceEndsAt time.Time, tolerated ...string) (Window, error) {
	if !validBuild(current) {
		return Window{}, ErrInvalidCurrentBuild
	}
	allowed := make(map[string]struct{}, len(tolerated))
	for _, build := range tolerated {
		if build != "" {
			if !validBuild(build) {
				return Window{}, errors.New("invalid tolerated build")
			}
			allowed[build] = struct{}{}
		}
	}
	return Window{
		current:     current,
		tolerated:   allowed,
		graceEndsAt: graceEndsAt,
	}, nil
}

// Wrap applies the window only to opted-in, versioned routes. Leave bootstrap
// and asset routes outside this wrapper so a retired browser can reload.
// A nil clock uses time.Now.
func (w Window) Wrap(next http.Handler, now func() time.Time) (http.Handler, error) {
	if next == nil || w.current == "" {
		return nil, errors.New("rollout: initialized window and handler required")
	}
	policy := w.TunnelPolicy(now)
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set(buildHeader, w.current)
		builds := r.Header.Values(buildHeader)
		if len(builds) > 1 {
			http.Error(rw, "ambiguous client build", http.StatusBadRequest)
			return
		}
		if _, retired := policy(r.Context(), r.Header.Get(buildHeader)); !retired {
			next.ServeHTTP(rw, r)
			return
		}
		// Werks v1.14.2 checks a static list on selected paths and always accepts
		// missing headers. Keep this time-dependent rejection byte-compatible.
		rw.Header().Set("X-FW-Reload-Max", "1")
		rw.Header().Set("Retry-After", "1")
		rw.Header().Set("Cache-Control", "no-store")
		rw.Header().Set("Content-Type", "application/json; charset=utf-8")
		rw.WriteHeader(http.StatusUpgradeRequired)
		if r.Method != http.MethodHead {
			// The response is committed. A disconnect cannot be retried.
			_, _ = io.WriteString(rw, `{"code":"FW-HYDRATE-VERSION-SKEW","message":"client build version is out of date; reload required","build":`+strconv.Quote(w.current)+"}")
		}
	}), nil
}

// WrapGRPC checks an authenticated HTTP/2 service request before invoking the
// typed handler. Use only on build-aware gRPC routes. A routed Werks proxy
// passes these trailers through to a WebSocket client.
func (w Window) WrapGRPC(next http.Handler, now func() time.Time) (http.Handler, error) {
	if next == nil || w.current == "" {
		return nil, errors.New("rollout: initialized window and handler required")
	}
	policy := w.TunnelPolicy(now)
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.Method != http.MethodPost {
			http.Error(rw, "expected HTTP/2 POST", http.StatusBadRequest)
			return
		}
		versions := r.Header.Values(grpcws.MetadataFWBuild)
		_, retired := policy(r.Context(), r.Header.Get(grpcws.MetadataFWBuild))
		if len(versions) <= 1 && !retired {
			next.ServeHTTP(rw, r)
			return
		}
		h := rw.Header()
		h.Set("Content-Type", "application/grpc")
		h.Add("Trailer", "Grpc-Status")
		if len(versions) > 1 {
			rw.WriteHeader(http.StatusOK)
			h.Set("Grpc-Status", strconv.Itoa(int(grpcws.InvalidArgument)))
			return
		}
		h.Add("Trailer", grpcws.MetadataFWReloadRequired)
		h.Add("Trailer", grpcws.MetadataFWBuild)
		rw.WriteHeader(http.StatusOK)
		h.Set("Grpc-Status", strconv.Itoa(int(grpcws.FailedPrecondition)))
		h.Set(grpcws.MetadataFWReloadRequired, "1")
		h.Set(grpcws.MetadataFWBuild, w.current)
	}), nil
}

func validBuild(build string) bool {
	if build == "" || len(build) > 128 {
		return false
	}
	for _, r := range build {
		if r <= 0x20 || r >= 0x7f || r == ',' {
			return false
		}
	}
	return true
}

// TunnelPolicy returns a dynamic policy for Werks grpcws. Expiry is evaluated
// on each OPEN, including calls on an already open socket.
func (w Window) TunnelPolicy(now func() time.Time) grpcws.BuildPolicy {
	if now == nil {
		now = time.Now
	}
	return func(_ context.Context, clientBuild string) (string, bool) {
		clientBuild = strings.TrimSpace(clientBuild)
		if w.current == "" {
			return "", true
		}
		if clientBuild == w.current {
			return w.current, false
		}
		if now().Before(w.graceEndsAt) {
			if clientBuild == "" {
				return w.current, false
			}
			_, ok := w.tolerated[clientBuild]
			return w.current, !ok
		}
		return w.current, true
	}
}
