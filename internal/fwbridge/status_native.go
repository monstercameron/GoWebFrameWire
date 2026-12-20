//go:build !js || !wasm

// Package fwbridge implements the Wire side of the fw adapter protocol.
package fwbridge

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWire/operator"
)

const maxStatusBodyBytes = 1 << 20

var (
	// ErrStatusConfig reports invalid endpoint, credential or scope configuration.
	ErrStatusConfig = errors.New("fwbridge: invalid status configuration")
	// ErrStatusRequest reports a failed or unsuccessful status request.
	ErrStatusRequest = errors.New("fwbridge: status request failed")
	// ErrStatusResponse reports an invalid or out-of-scope status response.
	ErrStatusResponse = errors.New("fwbridge: invalid status response")
)

// StatusConfig fixes the remote endpoint, bearer credential and application
// scope for one status request. Client may provide a transport with trusted
// TLS roots; its redirect policy and cookie jar are ignored. Timeout must be
// positive and no greater than two minutes.
type StatusConfig struct {
	URL           string
	BearerToken   string `json:"-"`
	ApplicationID string
	Timeout       time.Duration
	Client        *http.Client
}

// Status fetches one protected operator snapshot. The endpoint must be an
// absolute HTTPS URL without user information, query or fragment. Request and
// response failures are returned as stable errors without remote details.
func Status(ctx context.Context, cfg StatusConfig) (operator.Snapshot, error) {
	var empty operator.Snapshot
	if ctx == nil || !validStatusURL(cfg.URL) || !validBearer(cfg.BearerToken) || !validApplicationID(cfg.ApplicationID) || cfg.Timeout <= 0 || cfg.Timeout > 2*time.Minute {
		return empty, ErrStatusConfig
	}
	requestCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, cfg.URL, nil)
	if err != nil {
		return empty, ErrStatusConfig
	}
	req.Header.Set("Authorization", "Bearer "+cfg.BearerToken)
	req.Header.Set("Accept", "application/json")

	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if cfg.Client != nil {
		client.Transport = cfg.Client.Transport
	}
	resp, err := client.Do(req)
	if err != nil {
		return empty, ErrStatusRequest
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return empty, ErrStatusRequest
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return empty, ErrStatusResponse
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxStatusBodyBytes+1))
	if err != nil || len(body) > maxStatusBodyBytes {
		return empty, ErrStatusResponse
	}
	return decodeSnapshot(body, cfg.ApplicationID)
}

func decodeSnapshot(body []byte, app string) (operator.Snapshot, error) {
	var snapshot operator.Snapshot
	// The operator endpoint uses the v1 nanosecond representation. Keep v2's
	// strict member matching, duplicate detection and UTF-8 validation.
	if err := json.Unmarshal(body, &snapshot, json.RejectUnknownMembers(true), jsonv1.FormatDurationAsNano(true)); err != nil || !validSnapshot(snapshot, app) {
		return operator.Snapshot{}, ErrStatusResponse
	}
	// A missing or null metric must never look like a healthy zero.
	var fields map[string]jsontext.Value
	if json.Unmarshal(body, &fields) != nil || !present(fields, "application_id", "ready", "degraded", "active_http_requests", "active_sse", "checks", "unhealthy_checks", "dropped_logs", "draining", "subscribers") {
		return operator.Snapshot{}, ErrStatusResponse
	}
	if snapshot.RPC != nil && !hasMetrics(fields["rpc"], "requests", "errors", "in_flight") {
		return operator.Snapshot{}, ErrStatusResponse
	}
	if snapshot.Render != nil && !hasMetrics(fields["render"], "active", "waiting", "admitted", "rejected", "fallbacks", "total_wait", "first_byte_samples", "total_first_byte") {
		return operator.Snapshot{}, ErrStatusResponse
	}
	return snapshot, nil
}

func hasMetrics(raw jsontext.Value, keys ...string) bool {
	var fields map[string]jsontext.Value
	return json.Unmarshal(raw, &fields) == nil && present(fields, keys...)
}

func present(fields map[string]jsontext.Value, keys ...string) bool {
	for _, key := range keys {
		if value, ok := fields[key]; !ok || value.Kind() == jsontext.KindNull {
			return false
		}
	}
	return true
}

func validStatusURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.IsAbs() && strings.EqualFold(u.Scheme, "https") && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" && u.Opaque == ""
}

func validBearer(token string) bool {
	if token == "" || strings.TrimRight(token, "=") == "" {
		return false
	}
	padding := false
	for _, r := range token {
		if r == '=' {
			padding = true
			continue
		}
		if padding || !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-._~+/", r)) {
			return false
		}
	}
	return true
}

func validApplicationID(value string) bool {
	if value == "" || len(value) > 256 || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r < 0x21 || r == 0x7f {
			return false
		}
	}
	return true
}

func validSnapshot(snapshot operator.Snapshot, applicationID string) bool {
	if snapshot.ApplicationID != applicationID || !validApplicationID(snapshot.ApplicationID) || snapshot.ActiveHTTPRequests < 0 || snapshot.Subscribers < 0 {
		return false
	}
	if snapshot.ActiveSSE < 0 || snapshot.Checks < 0 || snapshot.UnhealthyChecks < 0 || snapshot.UnhealthyChecks > snapshot.Checks || len(snapshot.Activity) > 16 {
		return false
	}
	if snapshot.RPC != nil && (snapshot.RPC.Requests < 0 || snapshot.RPC.Errors < 0 || snapshot.RPC.InFlight < 0) {
		return false
	}
	if p := snapshot.Render; p != nil && (p.Active < 0 || p.Waiting < 0 || p.TotalWait < 0 || p.TotalFirstByte < 0) {
		return false
	}
	for _, entry := range snapshot.Activity {
		if entry.Tenant != snapshot.Activity[0].Tenant {
			return false
		}
		if !validApplicationID(entry.Tenant) || !validApplicationID(entry.Subject) || !validApplicationID(entry.ClientID) || !validApplicationID(entry.Operation) || !validApplicationID(entry.RequestID) || entry.RecordedAt.IsZero() {
			return false
		}
		switch entry.Outcome {
		case operator.ActivitySuccess, operator.ActivityDenied, operator.ActivityFailed, operator.ActivityCancelled:
		default:
			return false
		}
	}
	return true
}
