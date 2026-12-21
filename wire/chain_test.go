package wire_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/monstercameron/GoWebFrameWire/wire"
)

func TestChainOrderAndEarlyReturn(t *testing.T) {
	tests := []struct {
		name string
		stop bool
		want []string
	}{
		{
			name: "continues through the handler",
			want: []string{"a-in", "b-in", "handler", "b-out", "a-out"},
		},
		{
			name: "outer middleware finishes after inner middleware stops",
			stop: true,
			want: []string{"a-in", "b-in", "b-stop", "b-out", "a-out"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				got = append(got, "handler")
			})
			middleware := func(name string, stop bool) func(http.Handler) http.Handler {
				return func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						got = append(got, name+"-in")
						defer func() { got = append(got, name+"-out") }()
						if stop {
							got = append(got, name+"-stop")
							return
						}
						next.ServeHTTP(w, r)
					})
				}
			}

			handler := wire.Chain(next, middleware("a", false), middleware("b", tt.stop))
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got order %v, want %v", got, tt.want)
			}
		})
	}
}

func TestChainWithoutMiddlewareReturnsNext(t *testing.T) {
	next := http.NewServeMux()
	if got := wire.Chain(next); got != next {
		t.Errorf("got handler %p, want original handler %p", got, next)
	}
}

func TestChainMiddlewareCallsNextOnce(t *testing.T) {
	called := 0
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called++
	})
	middleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r)
		})
	}

	wire.Chain(next, middleware).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if got, want := called, 1; got != want {
		t.Fatalf("next calls = %d, want %d", got, want)
	}
}

func ExampleChain() {
	endpoint := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	addHeader := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Example", "wrapped")
			next.ServeHTTP(w, r)
		})
	}

	mux := http.NewServeMux()
	mux.Handle("GET /health", wire.Chain(endpoint, addHeader))

	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/health", nil))
	fmt.Println(recorder.Code, recorder.Header().Get("X-Example"))
	// Output: 204 wrapped
}
