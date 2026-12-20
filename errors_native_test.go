//go:build !js || !wasm

package wire

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
)

type fixedErrorMapper struct{ status *rpc.StatusError }

func (m fixedErrorMapper) Map(context.Context, error) *rpc.StatusError { return m.status }

type wrappedHTTPStatusError struct{ status int }

func (e wrappedHTTPStatusError) Error() string   { return "private identity detail" }
func (e wrappedHTTPStatusError) HTTPStatus() int { return e.status }

type headerStatusError struct{ headers http.Header }

func (headerStatusError) Error() string                  { return "private provider detail" }
func (headerStatusError) HTTPStatus() int                { return http.StatusServiceUnavailable }
func (e headerStatusError) ResponseHeaders() http.Header { return e.headers }

type structuredFieldError struct{ fields map[string]string }

func (e structuredFieldError) Error() string                  { return "private validation detail" }
func (e structuredFieldError) FieldErrors() map[string]string { return e.fields }
func (e structuredFieldError) ResponseHeaders() http.Header {
	return http.Header{"Retry-After": {"8"}, "Set-Cookie": {"secret=private"}}
}

func TestWriteErrorWithNewServer(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]string{"email": "invalid"}
	request := httptest.NewRequest(http.MethodPost, "/private", nil)
	recorder := httptest.NewRecorder()
	server.writeError(recorder, request, structuredFieldError{fields: fields})

	if got, want := recorder.Code, http.StatusUnprocessableEntity; got != want {
		t.Fatalf("status = %d, want %d", got, want)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := recorder.Header().Get("Retry-After"); got != "" {
		t.Fatalf("Retry-After = %q, want empty for an invalid status", got)
	}
	if got := recorder.Header().Get("Set-Cookie"); got != "" {
		t.Fatalf("Set-Cookie = %q, want empty", got)
	}
	if strings.Contains(recorder.Body.String(), "private validation detail") {
		t.Fatalf("response leaked internal detail: %q", recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), `"email":"invalid"`) {
		t.Fatalf("response omitted field errors: %q", recorder.Body.String())
	}
	fields["email"] = "mutated"
	if strings.Contains(recorder.Body.String(), "mutated") {
		t.Fatalf("response fields were not detached: %q", recorder.Body.String())
	}
}

func TestStatusErrorPreservesWrappedWerksStatusError(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	want := &rpc.StatusError{Status: http.StatusUpgradeRequired, Code: "FW-BUILD-RETIRED", Message: "reload required", Fields: map[string]string{"build": "old"}}
	got := server.statusError(context.Background(), fmt.Errorf("wrapped: %w", want))
	if got.Status != want.Status || got.Code != want.Code || got.Message != want.Message || got.Fields["build"] != "old" {
		t.Fatalf("statusError = %#v, want %#v", got, want)
	}
	got.Fields["build"] = "changed"
	if want.Fields["build"] != "old" {
		t.Fatalf("mapped fields aliased Werks error: %#v", want.Fields)
	}
}

func TestStatusErrorFindsWrappedHTTPStatus(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	got := server.statusError(context.Background(), fmt.Errorf("wrapped: %w", wrappedHTTPStatusError{status: http.StatusForbidden}))
	if got.Status != http.StatusForbidden || got.Code != "permission_denied" || got.Message != "access denied" {
		t.Fatalf("statusError = %#v, want safe 403", got)
	}
}

func TestStatusForCodeMapsHTTPAndRPCOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		code    string
		message string
	}{
		{"malformed request", http.StatusBadRequest, "invalid_argument", "invalid request"},
		{"validation", http.StatusUnprocessableEntity, "invalid_argument", "validation failed"},
		{"unauthenticated", http.StatusUnauthorized, "unauthenticated", "authentication required"},
		{"permission denied", http.StatusForbidden, "permission_denied", "access denied"},
		{"missing resource", http.StatusNotFound, "not_found", "resource not found"},
		{"conflict", http.StatusConflict, "aborted", "request conflicts with current state"},
		{"failed precondition", http.StatusPreconditionFailed, "failed_precondition", "request precondition failed"},
		{"large request", http.StatusRequestEntityTooLarge, "resource_exhausted", "request payload is too large"},
		{"retired build", http.StatusUpgradeRequired, "failed_precondition", "client build is no longer supported"},
		{"rate limited", http.StatusTooManyRequests, "resource_exhausted", "request limit exceeded"},
		{"bad gateway", http.StatusBadGateway, "unavailable", "service temporarily unavailable"},
		{"unavailable", http.StatusServiceUnavailable, "unavailable", "service temporarily unavailable"},
		{"deadline", http.StatusGatewayTimeout, "deadline_exceeded", "upstream deadline exceeded"},
		{"unexpected", http.StatusInternalServerError, "internal", "internal server error"},
		{"unknown client status", http.StatusGone, "request_failed", "gone"},
		{"unknown server status", http.StatusInsufficientStorage, "internal", "internal server error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := statusForCode(tc.status, nil)
			if got.Status != tc.status || got.Code != tc.code || got.Message != tc.message {
				t.Fatalf("statusForCode(%d) = %#v, want status=%d code=%q message=%q", tc.status, got, tc.status, tc.code, tc.message)
			}
		})
	}
}

func TestIdentityFailureThroughWrappedProtectedRoute(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	handler := server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server.writeError(w, r, fmt.Errorf("authorization: %w", identity.Unauthenticated().Err()))
	}))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/protected", nil))

	if got := recorder.Code; got != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", got, http.StatusUnauthorized)
	}
	if !strings.Contains(recorder.Body.String(), `"code":"unauthenticated"`) {
		t.Fatalf("response omitted auth status code: %q", recorder.Body.String())
	}
}

func TestWriteErrorUsesConfiguredMapperAndSafeHeaders(t *testing.T) {
	mapperStatus := &rpc.StatusError{Status: http.StatusTooManyRequests, Code: "quota", Message: "slow down"}
	server, err := New(WithErrorMapper(fixedErrorMapper{status: mapperStatus}))
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/private", nil)
	recorder := httptest.NewRecorder()
	server.writeError(recorder, request, errors.New("private provider secret"))

	if got := recorder.Code; got != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want %d", got, http.StatusTooManyRequests)
	}
	if strings.Contains(recorder.Body.String(), "private provider secret") {
		t.Fatalf("response leaked internal detail: %q", recorder.Body.String())
	}
	mapperStatus.Fields = map[string]string{"late": "mutation"}
	if strings.Contains(recorder.Body.String(), "late") {
		t.Fatalf("response reused mapper state: %q", recorder.Body.String())
	}
}

func TestWriteErrorCopiesOnlySafeHeaders(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/private", nil)
	recorder := httptest.NewRecorder()
	server.writeError(recorder, request, headerStatusError{headers: http.Header{
		"Retry-After": {"5"},
		"Set-Cookie":  {"private=secret"},
		"Location":    {"https://attacker.invalid/"},
	}})
	if got := recorder.Header().Get("Retry-After"); got != "5" {
		t.Fatalf("Retry-After = %q, want 5", got)
	}
	if got := recorder.Header().Get("Set-Cookie"); got != "" {
		t.Fatalf("Set-Cookie = %q, want empty", got)
	}
	if got := recorder.Header().Get("Location"); got != "" {
		t.Fatalf("Location = %q, want empty", got)
	}

	unsafe := httptest.NewRecorder()
	server.writeError(unsafe, request, headerStatusError{headers: http.Header{"Retry-After": {"5\r\nSet-Cookie: leaked=true"}}})
	if got := unsafe.Header().Get("Retry-After"); got != "" {
		t.Fatalf("unsafe Retry-After = %q, want empty", got)
	}
}

func TestWriteErrorDoesNotWriteAfterCancellation(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(http.MethodGet, "/private", nil).WithContext(ctx)
	recorder := httptest.NewRecorder()
	server.writeError(recorder, request, errors.New("private provider secret"))

	if recorder.Code != http.StatusOK || recorder.Body.Len() != 0 {
		t.Fatalf("canceled response = (%d, %q), want untouched response", recorder.Code, recorder.Body.String())
	}
}

func TestWriteErrorHeadHasNoBody(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodHead, "/private", nil)
	recorder := httptest.NewRecorder()
	server.writeError(recorder, request, wrappedHTTPStatusError{status: http.StatusForbidden})
	if recorder.Code != http.StatusForbidden || recorder.Body.Len() != 0 {
		t.Fatalf("HEAD response = (%d, %q), want 403 with no body", recorder.Code, recorder.Body.String())
	}
}
