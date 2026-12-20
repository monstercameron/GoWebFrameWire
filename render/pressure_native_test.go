//go:build !js || !wasm

package render

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

func TestPressureTracksAdmissionAndQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, MaxQueue: 1, QueueTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		release, err := a.Acquire(context.Background(), "/feed")
		if err != nil {
			t.Fatal(err)
		}
		queued := make(chan func(), 1)
		go func() {
			rel, err := a.Acquire(context.Background(), "/feed")
			if err != nil {
				return
			}
			queued <- rel
		}()
		synctest.Wait()
		got := a.Pressure()
		if got.Active != 1 || got.Waiting != 1 || got.Admitted != 1 {
			t.Fatalf("got pressure %+v, want one active, one waiting, and one admitted", got)
		}
		if _, err := a.Acquire(context.Background(), "/feed"); err == nil {
			t.Fatal("got nil error for full queue")
		}
		got = a.Pressure()
		if got.Rejected != 1 {
			t.Fatalf("got %d rejections, want 1", got.Rejected)
		}
		<-time.After(100 * time.Millisecond)
		release()
		(<-queued)()
		got = a.Pressure()
		if got.Active != 0 || got.Waiting != 0 || got.Admitted != 2 || got.TotalWait != 100*time.Millisecond {
			t.Fatalf("got final pressure %+v, want no active or waiting requests and two admissions", got)
		}
	})
}

func TestPressureCountsOnlyServedFallbackAndWrappedFirstBytes(t *testing.T) {
	a, err := New(Route{Pattern: "/feed", MaxInFlight: 1, Shell: []byte("safe shell")})
	if err != nil {
		t.Fatal(err)
	}
	block, err := a.Acquire(context.Background(), "/feed")
	if err != nil {
		t.Fatal(err)
	}
	handler := a.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		release, err := a.Acquire(r.Context(), "/feed")
		if err != nil {
			http.Error(w, "overloaded", http.StatusServiceUnavailable)
			return
		}
		release()
		if _, err := w.Write([]byte("page")); err != nil {
			t.Errorf("write page: %v", err)
		}
	}))
	fallback := httptest.NewRecorder()
	handler.ServeHTTP(fallback, httptest.NewRequest(http.MethodGet, "/feed", nil))
	if fallback.Code != http.StatusOK || fallback.Body.String() != "safe shell" {
		t.Fatalf("got fallback response %d %q, want served shell", fallback.Code, fallback.Body.String())
	}
	block()

	page := httptest.NewRecorder()
	handler.ServeHTTP(page, httptest.NewRequest(http.MethodGet, "/feed", nil))
	if page.Code != http.StatusOK || page.Body.String() != "page" {
		t.Fatalf("got page response %d %q, want rendered page", page.Code, page.Body.String())
	}
	got := a.Pressure()
	if got.Fallbacks != 1 || got.Rejected != 1 || got.Admitted != 2 {
		t.Fatalf("got outcomes %+v, want one fallback, rejection, and two admissions", got)
	}
	if got.FirstByteSamples != 2 || got.TotalFirstByte < 0 {
		t.Fatalf("got first-byte pressure %+v, want two wrapped samples", got)
	}
}

func TestPressureFirstByteWithoutShell(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, err := New(Route{Pattern: "/", MaxInFlight: 1})
		if err != nil {
			t.Fatal(err)
		}
		h := a.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-time.After(3 * time.Millisecond)
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Fatal(err)
			}
			<-time.After(5 * time.Millisecond)
			if _, err := w.Write([]byte("streamed")); err != nil {
				t.Fatal(err)
			}
		}))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if !rec.Flushed || rec.Body.String() != "streamed" {
			t.Fatal("lost flush or body")
		}
		if p := a.Pressure(); p.FirstByteSamples != 1 || p.TotalFirstByte != 3*time.Millisecond {
			t.Fatalf("got %+v, want a single sample at first flush", p)
		}
	})
}

func TestPressureNilAdmissionIsZero(t *testing.T) {
	var a *Admission
	if got := a.Pressure(); got != (Pressure{}) {
		t.Fatalf("got nil-admission pressure %+v, want zero value", got)
	}
}
