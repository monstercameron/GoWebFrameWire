//go:build !js || !wasm

package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWerks/rx"
	"github.com/monstercameron/GoWebFrameWerks/testkit"
	"github.com/monstercameron/GoWebFrameWire/operator"
	"github.com/monstercameron/GoWebFrameWire/render"
)

func TestDashboardSSRShowsScopedMetricsAndEscapesActivity(t *testing.T) {
	snapshot := rx.New(&operator.Snapshot{
		ApplicationID:      "orders",
		Ready:              true,
		ObservedAt:         time.Date(2026, time.December, 20, 18, 0, 0, 0, time.UTC),
		ActiveHTTPRequests: 7,
		DroppedLogs:        3,
		Subscribers:        2,
		RPC:                &operator.Calls{Requests: 11, Errors: 1, InFlight: 2},
		Render:             &render.Pressure{Active: 4, Waiting: 2, Admitted: 19, Rejected: 3, Fallbacks: 1, TotalWait: 1500 * time.Millisecond, FirstByteSamples: 8, TotalFirstByte: 3 * time.Second},
		Activity: []operator.ActivityEntry{{
			Tenant:     "private-tenant-must-not-appear",
			Operation:  "feed.post",
			Subject:    `operator <img src=x onerror="alert(1)">&`,
			ClientID:   `client<script>alert("x")</script>`,
			Outcome:    operator.ActivitySuccess,
			RequestID:  `corr<&"id`,
			RecordedAt: time.Date(2026, time.December, 20, 17, 59, 0, 123000000, time.UTC),
		}},
	})

	html := renderDashboard(t, snapshot)
	for _, want := range []string{
		"Operator dashboard", "Service status", "Ready", "Active HTTP requests", "Operator subscribers", "Dropped logs",
		"RPC activity", "Requests", "Render pressure", "Total admission wait", "Total time to first byte",
		"Dependency checks", "Unhealthy checks", "Active application SSE handlers", "Overload shell fallbacks",
		"Recent activity", "Client", "Subject", "Operation", "feed.post", "Outcome", "Correlation ID", "Timestamp",
		"client&lt;script&gt;alert(&#34;x&#34;)&lt;/script&gt;", "operator &lt;img src=x onerror=&#34;alert(1)&#34;&gt;&amp;", "corr&lt;&amp;&#34;id",
		"scope=\"col\"", "datetime=\"2026-12-20T17:59:00.123Z\"",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("SSR missing %q", want)
		}
	}
	for _, forbidden := range []string{"private-tenant-must-not-appear", `<img src=x`, `<script>alert`, "password", "bearer"} {
		if strings.Contains(html, forbidden) {
			t.Errorf("SSR exposed %q", forbidden)
		}
	}
}

func TestDashboardUnavailableClearsPreviousSnapshot(t *testing.T) {
	snapshot := rx.New(&operator.Snapshot{
		ApplicationID: "tenant-that-must-clear",
		Activity:      []operator.ActivityEntry{{ClientID: "client-that-must-clear", Subject: "subject-that-must-clear"}},
	})
	a := dashboardApp(snapshot)

	first, err := a.RenderToString(context.Background(), httptest.NewRequest(http.MethodGet, "/", nil))
	if err != nil {
		t.Fatalf("first RenderToString error: %v", err)
	}
	if !strings.Contains(first.HTML, "tenant-that-must-clear") {
		t.Fatal("initial SSR did not render available snapshot")
	}

	snapshot.Set(nil)
	second, err := a.RenderToString(context.Background(), httptest.NewRequest(http.MethodGet, "/", nil))
	if err != nil {
		t.Fatalf("unavailable RenderToString error: %v", err)
	}
	if !strings.Contains(second.HTML, "Status is currently unavailable.") {
		t.Fatal("unavailable SSR did not show status message")
	}
	for _, stale := range []string{"tenant-that-must-clear", "client-that-must-clear", "subject-that-must-clear"} {
		if strings.Contains(second.HTML, stale) {
			t.Errorf("unavailable SSR retained stale value %q", stale)
		}
	}
}

func TestDashboardLiveTransitions(t *testing.T) {
	snapshot := rx.New[*operator.Snapshot](nil)
	dom := testkit.Mount(t, func(ctx context.Context) h.Node { return Dashboard(ctx, snapshot.Get) })
	content := func() string { return dom.QueryAll("section")[0].Text() }
	snapshot.Set(&operator.Snapshot{
		ApplicationID: "feed-a", Ready: true, RPC: &operator.Calls{Requests: 312},
		Render: &render.Pressure{Active: 18}, Activity: []operator.ActivityEntry{{Subject: "sensitive-subject"}},
	})
	if got := content(); !strings.Contains(got, "sensitive-subject") || !strings.Contains(got, "312") {
		t.Fatalf("first update missing data: %s", got)
	}
	snapshot.Set(&operator.Snapshot{ApplicationID: "feed-a", Degraded: true, Checks: 3, UnhealthyChecks: 2, ActiveSSE: 47})
	got := content()
	for _, want := range []string{"Not ready", "47", "No recent activity."} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q after update: %s", want, got)
		}
	}
	for _, private := range []string{"sensitive-subject", "RPC activity", "Render pressure"} {
		if strings.Contains(got, private) {
			t.Errorf("stale %q after update: %s", private, got)
		}
	}
	snapshot.Set(nil)
	if got := content(); strings.Contains(got, "feed-a") || !strings.Contains(got, "unavailable") {
		t.Fatalf("stale view after revocation: %s", got)
	}
}

func TestDashboardClearsOnBrokenStreamAndDropsLateFrames(t *testing.T) {
	for _, tc := range []struct {
		name        string
		breakStream func(*rpc.StreamFeed)
	}{
		{"malformed", func(f *rpc.StreamFeed) { f.Message([]byte("{")) }},
		{"truncated", func(f *rpc.StreamFeed) { f.Truncate(nil) }},
		{"other app", func(f *rpc.StreamFeed) { f.Message([]byte(`{"application_id":"feed-b"}`)) }},
		{"end", func(f *rpc.StreamFeed) { f.End() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var feed *rpc.StreamFeed
			ctx := rpc.WithTransport(t.Context(), func(_ context.Context, _ string, _ rpc.ProcedureKind, _ rpc.Codec, _, out any) error {
				feed = out.(*rpc.StreamFeed)
				return nil
			})
			snapshot := LiveSnapshot(ctx, "feed-a")
			dom := testkit.Mount(t, func(ctx context.Context) h.Node { return Dashboard(ctx, snapshot.Get) })
			frame := []byte(`{"application_id":"feed-a","ready":true}`)
			feed.Message(frame)
			if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "feed-a") {
				t.Fatalf("missing initial snapshot: %s", got)
			}
			tc.breakStream(feed)
			feed.Message(frame)
			if feed.Context().Err() == nil || snapshot.Peek() != nil {
				t.Fatal("stream failure did not cancel and clear signal")
			}
			if got := dom.QueryAll("section")[0].Text(); !strings.Contains(got, "unavailable") || strings.Contains(got, "feed-a") {
				t.Fatalf("late frame restored lost access: %s", got)
			}
		})
	}
}

func TestDashboardUnavailableForNilGetter(t *testing.T) {
	mux := router.New()
	mux.Handle("/", func(ctx context.Context, _ *router.Context) h.Node {
		return Dashboard(ctx, nil)
	})
	html := testkit.RenderSSR(t, app.New(nil, app.WithRouter(mux)), "/").HTML
	if !strings.Contains(html, "Status is currently unavailable.") {
		t.Fatal("nil getter did not show the unavailable state")
	}
}

func renderDashboard(t *testing.T, snapshot *rx.Signal[*operator.Snapshot]) string {
	t.Helper()
	return testkit.RenderSSR(t, dashboardApp(snapshot), "/").HTML
}

func dashboardApp(snapshot *rx.Signal[*operator.Snapshot]) *app.App {
	mux := router.New()
	mux.Handle("/", func(ctx context.Context, _ *router.Context) h.Node {
		return Dashboard(ctx, snapshot.Get)
	})
	return app.New(nil, app.WithRouter(mux))
}
