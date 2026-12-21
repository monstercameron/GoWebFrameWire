//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/audit"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/trace"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type eventRecorder struct {
	events []audit.Event
	err    error
}

func (s *eventRecorder) Record(_ context.Context, e audit.Event) error {
	s.events = append(s.events, e)
	return s.err
}

func TestAuditedAction(t *testing.T) {
	contract := rpc.NewRegistry()
	action := rpc.Action[string, int](contract, "feed.publish")
	op, err := identity.NewOperation(action.Name())
	if err != nil {
		t.Fatal(err)
	}
	var records eventRecorder
	var logs bytes.Buffer
	var effects int
	var span rpc.TraceContext
	s, err := wire.New(
		wire.WithRegistry(contract), wire.WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(action, func(ctx context.Context, _ string) (int, error) {
			span, _ = rpc.TraceFromContext(ctx)
			err := audit.Before(ctx, op, &records, func(context.Context) error {
				effects++
				return nil
			})
			return effects, err
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	var httpSpan rpc.TraceContext
	wrapped := s.Wrap(s.Binding().HTTPHandler())
	handler := trace.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpSpan, _ = rpc.TraceFromContext(r.Context())
		wrapped.ServeHTTP(w, r)
	}), false)
	parent := rpc.NewTraceContext()
	for _, tc := range []struct {
		authorized, fail         bool
		status, writes, attempts int
	}{
		{false, false, 401, 0, 0}, {true, true, 503, 0, 1}, {true, false, 200, 1, 2},
	} {
		records.err = nil
		if tc.fail {
			records.err = &rpc.StatusError{Status: 422, Code: "private", Message: "SYN_SINK", Fields: map[string]string{"private": "SYN_PROVIDER"}}
		}
		r := httptest.NewRequest("POST", "https://example.test/_fw/rpc/feed.publish?email=alice%40example.test", strings.NewReader(`"SYN_BODY"`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Traceparent", rpc.FormatTraceparent(parent))
		r.Header.Set("Baggage", "user=SYN_USER")
		if tc.authorized {
			r.Header.Set("Authorization", "Bearer SYN_TOKEN")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.status || effects != tc.writes || len(records.events) != tc.attempts {
			t.Fatalf("status/effects/attempts = %d/%d/%d, want %d/%d/%d: %s", w.Code, effects, len(records.events), tc.status, tc.writes, tc.attempts, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "SYN_") {
			t.Fatalf("response leaked provider detail: %s", w.Body.String())
		}
		if !tc.authorized {
			continue
		}
		e := records.events[len(records.events)-1]
		if e.RequestID == "" || e.RequestID != w.Header().Get(app.HeaderFWRequestID) || e.Subject != "user-1" || e.Operation != op.Name() || e.Outcome != "attempt" {
			t.Errorf("incorrect audit record: %+v", e)
		}
		if span.TraceID != parent.TraceID || span.SpanID == httpSpan.SpanID || span.Sampled || !span.Valid() {
			t.Errorf("RPC span = %+v, want local child of %+v", span, httpSpan)
		}
	}
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String()+fmt.Sprint(records.events), "SYN_") || strings.Contains(logs.String()+fmt.Sprint(records.events), "alice@example.test") || !strings.Contains(logs.String(), parent.TraceID) || !strings.Contains(logs.String(), httpSpan.SpanID) {
		t.Fatalf("unsafe or incomplete diagnostics: %s", logs.String())
	}
}
