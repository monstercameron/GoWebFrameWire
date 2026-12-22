//go:build !js || !wasm

package render

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWerks/rx"
)

// Render admission and latency targets copied from docs/budgets.md.
const (
	envelopeActive    = 16
	envelopeQueue     = 64
	envelopeWait      = 250 * time.Millisecond
	envelopeDeadline  = 2 * time.Second
	envelopeP95       = time.Second
	envelopeP99       = 2 * time.Second
	envelopeSlack     = 750 * time.Millisecond // scheduling on a busy machine
	envelopeRowMarkup = "row of the fixed page"
)

type envelopeReply struct {
	status int
	body   string
	took   time.Duration
	err    error
}

func envelopeServer(t *testing.T, load func(context.Context) error) (*Admission, func(path string) envelopeReply) {
	t.Helper()
	page := router.Loaded(
		func(ctx context.Context, _ *router.Context) (int, error) { return 100, load(ctx) },
		func(_ context.Context, _ *router.Context, rows rx.Read[int]) h.Node {
			var out []h.Item
			for range rows.Peek() {
				out = append(out, h.P(h.T(envelopeRowMarkup)))
			}
			return h.Div(out...)
		},
	)
	mux := router.New()
	mux.Handle("/feed", page)
	mux.Handle("/denied", page, router.WithGuard(func(context.Context, *router.Context) router.GuardResult {
		return router.Deny(errors.New("denied"))
	}))
	mux.Handle("/moved", page, router.WithGuard(func(context.Context, *router.Context) router.GuardResult {
		// Werks follows a local redirect itself and admits only its target.
		return router.ExternalRedirect("https://example.com/", http.StatusFound)
	}))
	var routes []Route
	for _, pattern := range []string{"/feed", "/denied", "/moved"} {
		routes = append(routes, Route{Pattern: pattern, MaxInFlight: envelopeActive, MaxQueue: envelopeQueue, QueueTimeout: envelopeWait, RenderTimeout: envelopeDeadline})
	}
	admission, err := New(routes...)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(admission.Wrap(app.New(mux, app.WithSSRAdmission(admission), app.WithSSRObserver(admission.ObserveSSR)).Handler(app.WithSSRMode(app.SSRBuffered))))
	t.Cleanup(srv.Close)
	client := srv.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.Transport.(*http.Transport).MaxIdleConnsPerHost = 2 * (envelopeActive + envelopeQueue)
	return admission, func(path string) envelopeReply {
		started := time.Now()
		res, err := client.Get(srv.URL + path)
		if err != nil {
			return envelopeReply{err: err}
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		return envelopeReply{status: res.StatusCode, body: string(body), took: time.Since(started), err: err}
	}
}

func waitPressure(t *testing.T, a *Admission, active, waiting int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		p := a.Pressure()
		if p.Active == active && p.Waiting == waiting {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("active %d, waiting %d; want %d and %d", p.Active, p.Waiting, active, waiting)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestRenderEnvelopeSaturation holds every slot and fills the queue at the
// reference limits.
func TestRenderEnvelopeSaturation(t *testing.T) {
	admission, get := envelopeServer(t, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	var wg sync.WaitGroup
	active := make([]envelopeReply, envelopeActive)
	for i := range active {
		wg.Go(func() { active[i] = get("/feed") })
	}
	waitPressure(t, admission, envelopeActive, 0)
	queued := make([]envelopeReply, envelopeQueue)
	for i := range queued {
		wg.Go(func() { queued[i] = get("/feed") })
	}
	waitPressure(t, admission, envelopeActive, envelopeQueue)

	// The queue is full: refuse now instead of waiting.
	if r := get("/feed"); r.err != nil || r.status != http.StatusServiceUnavailable {
		t.Errorf("request over the queue limit = %d, %v, want 503", r.status, r.err)
	} else if p := admission.Pressure(); p.Waiting != envelopeQueue {
		t.Errorf("refusal took %s and outlived the queue (%d waiting)", r.took, p.Waiting)
	}
	before := admission.Pressure().Admitted
	if r := get("/denied"); r.err != nil || r.status == http.StatusOK || r.status == http.StatusServiceUnavailable || strings.Contains(r.body, envelopeRowMarkup) {
		t.Errorf("denied route = %d, %v, want a denial", r.status, r.err)
	}
	if r := get("/moved"); r.err != nil || r.status != http.StatusFound {
		t.Errorf("redirect = %d, %v, want 302", r.status, r.err)
	}
	if after := admission.Pressure().Admitted; after != before {
		t.Errorf("denied and redirected routes took %d render slots", after-before)
	}

	wg.Wait()
	for _, r := range queued {
		if r.err != nil || r.status != http.StatusServiceUnavailable || r.took < envelopeWait || r.took > envelopeWait+envelopeSlack {
			t.Errorf("queued request = %d after %s, %v, want 503 after %s", r.status, r.took, r.err, envelopeWait)
		}
	}
	for _, r := range active {
		if r.err != nil || r.status == http.StatusOK || r.took < envelopeDeadline || r.took > envelopeDeadline+envelopeSlack {
			t.Errorf("blocked render = %d after %s, %v, want an error at %s", r.status, r.took, r.err, envelopeDeadline)
		}
	}
	p := admission.Pressure()
	if p.Active != 0 || p.Waiting != 0 || p.Admitted != envelopeActive || p.Rejected != envelopeQueue+1 {
		t.Errorf("final pressure = %+v, want %d admitted, %d rejected and nothing held", p, envelopeActive, envelopeQueue+1)
	}
}

// TestRenderEnvelopeLatency keeps 80 clients, the most the envelope admits, on
// one page whose loader takes 20 ms.
func TestRenderEnvelopeLatency(t *testing.T) {
	admission, get := envelopeServer(t, func(ctx context.Context) error {
		select {
		case <-time.After(20 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	const perClient = 20
	var mu sync.Mutex
	var ok []time.Duration
	refused := 0
	var wg sync.WaitGroup
	for range envelopeActive + envelopeQueue {
		wg.Go(func() {
			for range perClient {
				r := get("/feed")
				mu.Lock()
				switch {
				case r.err == nil && r.status == http.StatusOK && strings.Count(r.body, envelopeRowMarkup) == 100:
					ok = append(ok, r.took)
				case r.err == nil && r.status == http.StatusServiceUnavailable:
					refused++
				default:
					t.Errorf("render = %d, %v", r.status, r.err)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(ok) == 0 {
		t.Fatal("no render succeeded")
	}
	slices.Sort(ok)
	rank := func(p int) time.Duration { return ok[(len(ok)*p+99)/100-1] }
	t.Logf("%d renders, %d refused: p50 %s, p95 %s, p99 %s, max %s", len(ok), refused, rank(50), rank(95), rank(99), ok[len(ok)-1])
	if rank(95) > envelopeP95 || rank(99) > envelopeP99 {
		t.Errorf("p95 %s and p99 %s, want at most %s and %s", rank(95), rank(99), envelopeP95, envelopeP99)
	}
	if p := admission.Pressure(); p.Active != 0 || p.Waiting != 0 || p.Admitted != uint64(len(ok)) || p.Rejected != uint64(refused) {
		t.Errorf("final pressure = %+v, want %d admitted and %d rejected", p, len(ok), refused)
	}
}
