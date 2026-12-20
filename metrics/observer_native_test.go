//go:build !js || !wasm

package metrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
)

var _ app.Observer = observer{}

func TestWerksHandlerObserver(t *testing.T) {
	r, err := New("page.home")
	if err != nil {
		t.Fatal(err)
	}
	mux := router.New()
	mux.Handle("/", func(context.Context, *router.Context) h.Node { return h.H1(h.T("Home")) })
	serverApp := app.New(mux)
	handler := serverApp.Handler(app.WithObserver(r.Observer("page.home")))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("got status %d, want %d", response.Code, http.StatusOK)
	}
	got := r.Snapshot()
	if len(got) != 2 || got[0].Method != "page.home" || got[0].Counts[OutcomeSuccess] != 1 || got[0].TotalDuration <= 0 {
		t.Fatalf("got snapshots %+v, want one successful Werks render", got)
	}
	if got[1].Method != unknownMethod || got[1].Counts[OutcomeSuccess] != 0 {
		t.Fatalf("got unknown bucket %+v, want empty", got[1])
	}
}

func TestRegistryBoundsOutcomesAndSnapshotOwnership(t *testing.T) {
	if _, err := New("a", "a"); err == nil {
		t.Fatal("New accepted duplicate methods")
	}
	if _, err := New("/users/123?token=secret"); err == nil {
		t.Fatal("accepted a request path as a label")
	}
	if _, err := New(unknownMethod); err == nil {
		t.Fatal("New accepted reserved method")
	}
	methods := make([]string, MaxMethods+1)
	for i := range methods {
		methods[i] = string(rune('a' + i))
	}
	if _, err := New(methods...); err == nil {
		t.Fatal("New accepted too many methods")
	}
	r, err := New("known")
	if err != nil {
		t.Fatal(err)
	}
	r.Observer("known").OnRenderEnd(context.Background(), http.StatusOK, 5*time.Millisecond, nil)
	r.Observer("unregistered/secret-id").OnRenderEnd(context.Background(), http.StatusBadRequest, 3*time.Millisecond, nil)
	r.Observer("another-secret").OnRenderEnd(context.Background(), http.StatusInternalServerError, 7*time.Millisecond, errors.New("private detail"))
	r.Observer("known").OnRenderEnd(context.Background(), 0, -time.Second, context.Canceled)
	r.Observer("known").OnRenderEnd(context.Background(), 200, time.Second, errors.New("late stream failure"))
	got := r.Snapshot()
	known := got[0]
	if known.Counts[OutcomeSuccess] != 1 || known.Counts[OutcomeCancelled] != 1 || known.Counts[OutcomeClientError] != 0 || known.Counts[OutcomeServerError] != 1 {
		t.Fatalf("got known counters %+v", known.Counts)
	}
	unknown := got[1]
	if unknown.Method != unknownMethod || unknown.Counts[OutcomeClientError] != 1 || unknown.Counts[OutcomeServerError] != 1 {
		t.Fatalf("got unknown snapshot %+v", unknown)
	}
	unknown.Counts[OutcomeSuccess] = 999
	if r.Snapshot()[1].Counts[OutcomeSuccess] != 0 {
		t.Fatal("mutating snapshot changed registry state")
	}
	if len(r.Snapshot()) > MaxMethods+1 {
		t.Fatalf("got %d method labels, max is %d", len(r.Snapshot()), MaxMethods+1)
	}
}

func TestRegistryConcurrentObservers(t *testing.T) {
	r, err := New("rpc.read")
	if err != nil {
		t.Fatal(err)
	}
	const workers = 12
	const calls = 300
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			obs := r.Observer("rpc.read")
			for range calls {
				obs.OnRenderEnd(context.Background(), http.StatusOK, time.Microsecond, nil)
			}
		})
	}
	wg.Wait()
	got := r.Snapshot()[0]
	if got.Counts[OutcomeSuccess] != workers*calls || got.TotalDuration != workers*calls*time.Microsecond || got.MaxDuration != time.Microsecond {
		t.Fatalf("got concurrent snapshot %+v", got)
	}
}
