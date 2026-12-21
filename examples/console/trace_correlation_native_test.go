//go:build !js || !wasm

package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	wiretrace "github.com/monstercameron/GoWebFrameWire/trace"
)

func TestCrossServiceTraceCorrelation(t *testing.T) {
	var appTrace, serviceTrace, serviceParent rpc.TraceContext
	serviceHandler := wiretrace.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var ok bool
		serviceTrace, ok = rpc.TraceFromContext(r.Context())
		if !ok {
			t.Error("service request has no trace context")
		}
		w.WriteHeader(http.StatusNoContent)
	}), true)
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serviceParent, _ = rpc.ParseTraceparent(r.Header.Get(rpc.TraceparentHeader))
		serviceHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(service.Close)

	app := httptest.NewServer(wiretrace.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var ok bool
		appTrace, ok = rpc.TraceFromContext(r.Context())
		if !ok {
			t.Error("app request has no trace context")
			return
		}
		out, err := http.NewRequestWithContext(r.Context(), http.MethodGet, service.URL, nil)
		if err != nil {
			t.Error(err)
			return
		}
		ctx, err := wiretrace.InjectHTTP(r.Context(), out.Header)
		if err != nil {
			t.Error(err)
			return
		}
		out = out.WithContext(ctx)
		res, err := http.DefaultClient.Do(out)
		if err != nil {
			t.Error(err)
			return
		}
		res.Body.Close()
		w.WriteHeader(http.StatusNoContent)
	}), true))
	t.Cleanup(app.Close)

	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, app.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set(rpc.TraceparentHeader, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusNoContent)
	}
	if appTrace.TraceID == "" || serviceTrace.TraceID != appTrace.TraceID {
		t.Fatalf("trace IDs: app %q, service %q; want same nonempty trace", appTrace.TraceID, serviceTrace.TraceID)
	}
	if serviceParent.SpanID == appTrace.SpanID || serviceTrace.SpanID == serviceParent.SpanID {
		t.Fatalf("service parent = %+v, service trace = %+v, app trace = %+v; want separate downstream and service spans", serviceParent, serviceTrace, appTrace)
	}
	if serviceParent.TraceID != appTrace.TraceID {
		t.Fatalf("service parent = %+v, app trace = %+v; want correlated trace IDs", serviceParent, appTrace)
	}
}
