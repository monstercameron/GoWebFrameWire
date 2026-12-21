//go:build !js || !wasm

package wire_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWerks/rx"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type shellRecorder struct {
	*httptest.ResponseRecorder
	once    sync.Once
	flushed chan struct{}
}

func (w *shellRecorder) Flush() {
	w.ResponseRecorder.Flush()
	w.once.Do(func() { close(w.flushed) })
}

func TestRenderDispatchNeverMutates(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		mode         app.SSRMode
	}{
		{"buffered", http.MethodGet, app.SSRBuffered},
		{"head", http.MethodHead, app.SSRBuffered},
		{"deferred", http.MethodGet, app.SSRStream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			reg := rpc.NewRegistry()
			read := rpc.Query[int, int](reg, "feed.read")
			write := rpc.Action[int, int](reg, "feed.write")
			var queries, checks, mutations, attempts atomic.Int32
			var s *wire.Server
			rejectWrite := func(ctx context.Context) {
				attempts.Add(1)
				if !rpc.IsSSR(ctx) {
					t.Error("lost SSR marker")
				}
				if _, err := write.Call(ctx, 1); err == nil {
					t.Error("render allowed direct action")
				}
				if _, err := rpc.Invoke[int, int](ctx, s.Binding(), write, 1); err == nil {
					t.Error("render allowed local action")
				}
			}
			var err error
			s, err = wire.New(wire.WithRegistry(reg), wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
				wire.WithProcedure(read, func(ctx context.Context, n int) (int, error) {
					queries.Add(1)
					rejectWrite(ctx)
					return n + 1, nil
				}, func(context.Context, identity.Principal) identity.Outcome { checks.Add(1); return identity.Allow() }),
				wire.WithProcedure(write, func(context.Context, int) (int, error) { mutations.Add(1); return 0, nil }, func(context.Context, identity.Principal) identity.Outcome {
					t.Error("render reached action policy")
					return identity.Allow()
				}))
			if err != nil {
				t.Fatal(err)
			}
			rec := &shellRecorder{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{})}
			mux := router.New()
			mux.Handle("/feed", func(ctx context.Context, _ *router.Context) h.Node {
				rejectWrite(ctx)
				if n, err := read.Call(ctx, 1); err != nil || n != 2 {
					t.Errorf("SSR read got %d, %v", n, err)
				}
				if tc.mode != app.SSRStream {
					return h.T("page")
				}
				res := rx.NewResource(ctx, func(ctx context.Context) (int, error) {
					select {
					case <-rec.flushed:
						return 1, nil
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				})
				return h.Suspense(h.T("loading"), func(context.Context) h.Node {
					return h.Await(res, func(ctx context.Context, _ rx.Read[int]) h.Node {
						rejectWrite(ctx)
						return h.T("complete")
					})
				})
			})
			handler := app.New(mux, s.SSROptions()...).Handler(app.WithSSRMode(tc.mode))
			req := httptest.NewRequestWithContext(ctx, tc.method, "https://example.test/feed", nil)
			req.Header.Set("Authorization", "Bearer fixture")
			s.Wrap(handler).ServeHTTP(rec, req)
			want := int32(2)
			if tc.mode == app.SSRStream {
				want++
			}
			if rec.Code != 200 || attempts.Load() != want || queries.Load() != 1 || checks.Load() != 1 || mutations.Load() != 0 {
				t.Fatalf("status %d, render paths %d (want %d), reads %d, checks %d, mutations %d", rec.Code, attempts.Load(), want, queries.Load(), checks.Load(), mutations.Load())
			}
		})
	}
}

func TestReadOnlyRoutesDenyActionsWithoutRenderSetup(t *testing.T) {
	reg := rpc.NewRegistry()
	action := rpc.Action[int, int](reg, "feed.edit")
	s, err := wire.New(wire.WithRegistry(reg),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithProcedure(action, func(context.Context, int) (int, error) {
			t.Error("unexpected mutation")
			return 0, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			t.Error("read-only request reached action admission")
			return identity.Allow()
		}))
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := wire.BindAdmission(s, action)
	if err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		r := httptest.NewRequest(method, "/feed", nil)
		r.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, err := rpc.Invoke[int, int](r.Context(), s.Binding(), action, 1); err == nil {
				t.Error("local action was allowed")
			}
			if err := prepare(r.Context(), func(context.Context) error { return nil }); err == nil {
				t.Error("action preparation was allowed")
			}
			w.WriteHeader(http.StatusNoContent)
		})).ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Fatalf("%s got %d, want 204", method, w.Code)
		}
	}
}
