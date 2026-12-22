//go:build !js || !wasm

package wire

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/dependency"
	"github.com/monstercameron/GoWebFrameWire/gateway"
)

type pathFailure struct {
	name  string
	serve func(http.ResponseWriter, *http.Request)
}

func TestFailurePathsDoNotReplayRequests(t *testing.T) {
	failures := []pathFailure{
		{name: "connection reset", serve: func(w http.ResponseWriter, r *http.Request) {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				return
			}
			conn, _, err := http.NewResponseController(w).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}},
		{name: "502", serve: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, "upstream unavailable")
		}},
		{name: "503 with Retry-After", serve: func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "upstream unavailable")
		}},
		{name: "timeout", serve: func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(450 * time.Millisecond):
			}
			http.Error(w, "upstream unavailable", http.StatusGatewayTimeout)
		}},
	}
	requests := []struct {
		name, method, key string
	}{
		{name: "post", method: http.MethodPost},
		{name: "get", method: http.MethodGet},
		{name: "post with idempotency key", method: http.MethodPost, key: "request-123"},
	}
	paths := []string{"middleware chain", "gateway reverse proxy", "dependency retry"}

	for _, failure := range failures {
		for _, requestCase := range requests {
			for _, path := range paths {
				t.Run(failure.name+"/"+requestCase.name+"/"+path, func(t *testing.T) {
					var failedCalls atomic.Int32
					var idempotencyKeySeen atomic.Bool
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path == "/healthy" {
							w.WriteHeader(http.StatusNoContent)
							return
						}
						failedCalls.Add(1)
						if r.Header.Get("Idempotency-Key") == requestCase.key && requestCase.key != "" {
							idempotencyKeySeen.Store(true)
						}
						if _, err := io.Copy(io.Discard, r.Body); err != nil {
							return
						}
						failure.serve(w, r)
					}))
					t.Cleanup(upstream.Close)

					var handler http.Handler
					var endpointBase, healthyURL string
					upstreamClient := upstream.Client()
					client := upstreamClient
					switch path {
					case "middleware chain":
						server, err := New()
						if err != nil {
							t.Fatal(err)
						}
						handler = Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if r.URL.Path == "/healthy" {
								w.WriteHeader(http.StatusNoContent)
								return
							}
							err := forwardOnce(r.Context(), upstreamClient, upstream.URL, r)
							server.writeError(w, r, err)
						}), requestIDTestMiddleware, pathUnwrapMiddleware)
						proxy := httptest.NewServer(handler)
						t.Cleanup(proxy.Close)
						client = proxy.Client()
						endpointBase = proxy.URL
						healthyURL = proxy.URL + "/healthy"
					case "gateway reverse proxy":
						target, err := url.Parse(upstream.URL)
						if err != nil {
							t.Fatal(err)
						}
						g, err := gateway.New(gateway.WithUpstream("app.example.test", gateway.Upstream{
							Target: target,
							Ready:  func(context.Context) error { return nil },
						}))
						if err != nil {
							t.Fatal(err)
						}
						proxy := httptest.NewServer(g.Handler())
						t.Cleanup(proxy.Close)
						client = proxy.Client()
						endpointBase = proxy.URL
						healthyURL = proxy.URL + "/healthy"
					case "dependency retry":
						handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if r.URL.Path == "/healthy" {
								w.WriteHeader(http.StatusNoContent)
								return
							}
							_, err := dependency.Do(r.Context(), dependency.Policy{}, func(ctx context.Context) (*http.Response, error) {
								resp, err := requestUpstream(ctx, upstreamClient, upstream.URL, r)
								if err != nil {
									return nil, err
								}
								if resp.StatusCode >= 400 {
									_ = resp.Body.Close()
									return nil, pathHTTPError{status: resp.StatusCode}
								}
								return resp, nil
							})
							if err != nil {
								(&Server{}).writeError(w, r, err)
							}
						})
						proxy := httptest.NewServer(Chain(handler, requestIDTestMiddleware, pathUnwrapMiddleware))
						t.Cleanup(proxy.Close)
						client = proxy.Client()
						endpointBase = proxy.URL
						healthyURL = proxy.URL + "/healthy"
					}

					body := "mutation"
					if requestCase.method == http.MethodGet {
						body = ""
					}
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					req, err := http.NewRequestWithContext(ctx, requestCase.method, endpointBase+"/fail", strings.NewReader(body))
					if err != nil {
						t.Fatal(err)
					}
					if requestCase.key != "" {
						req.Header.Set("Idempotency-Key", requestCase.key)
					}
					if path == "gateway reverse proxy" {
						req.Host = "app.example.test"
					}
					resp, err := client.Do(req)
					if err != nil {
						t.Fatalf("request returned transport error: %v", err)
					}
					responseBody, err := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					if err != nil {
						t.Fatal(err)
					}
					if failedCalls.Load() != 1 {
						t.Fatalf("upstream saw %d failed requests, want exactly one", failedCalls.Load())
					}
					if requestCase.key != "" && !idempotencyKeySeen.Load() {
						t.Fatal("upstream did not receive the idempotency key")
					}
					if strings.Contains(string(responseBody), "SYN_INTERNAL") || strings.Contains(string(responseBody), "private upstream") {
						t.Fatalf("response exposed internal detail: %q", responseBody)
					}
					if path != "gateway reverse proxy" && !strings.Contains(string(responseBody), "\"code\"") {
						t.Fatalf("expected one sanitized error envelope, got status=%d body=%q", resp.StatusCode, responseBody)
					}
					if (path == "middleware chain" || path == "dependency retry") && resp.Header.Get("X-Request-ID") != "test-request" {
						t.Fatalf("request ID = %q, want test-request", resp.Header.Get("X-Request-ID"))
					}

					healthyReq, err := http.NewRequest(http.MethodGet, healthyURL, nil)
					if err != nil {
						t.Fatal(err)
					}
					if path == "gateway reverse proxy" {
						healthyReq.Host = "app.example.test"
					}
					healthyResp, err := client.Do(healthyReq)
					if err != nil {
						t.Fatalf("healthy route request: %v", err)
					}
					_ = healthyResp.Body.Close()
					if healthyResp.StatusCode != http.StatusNoContent {
						t.Fatalf("healthy route status = %d, want 204", healthyResp.StatusCode)
					}
				})
			}
		}
	}
}

func requestIDTestMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "test-request")
		next.ServeHTTP(w, r)
	})
}

type pathUnwrapWriter struct{ http.ResponseWriter }

func (w pathUnwrapWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func pathUnwrapMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(pathUnwrapWriter{ResponseWriter: w}, r)
	})
}

type pathHTTPError struct {
	status int
	inner  error
}

func (e pathHTTPError) Error() string   { return fmt.Sprintf("upstream returned %d", e.status) }
func (e pathHTTPError) Unwrap() error   { return e.inner }
func (e pathHTTPError) HTTPStatus() int { return e.status }
func (e pathHTTPError) ResponseHeaders() http.Header {
	if e.status == http.StatusServiceUnavailable {
		return http.Header{"Retry-After": {"0"}}
	}
	return nil
}

func forwardOnce(ctx context.Context, client *http.Client, base string, incoming *http.Request) error {
	resp, err := requestUpstream(ctx, client, base, incoming)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return pathHTTPError{status: resp.StatusCode}
	}
	return nil
}

func requestUpstream(ctx context.Context, client *http.Client, base string, incoming *http.Request) (*http.Response, error) {
	var body io.Reader
	if incoming.Body != nil {
		data, err := io.ReadAll(incoming.Body)
		if err != nil {
			return nil, err
		}
		body = strings.NewReader(string(data))
	}
	req, err := http.NewRequestWithContext(ctx, incoming.Method, base+"/fail", body)
	if err != nil {
		return nil, err
	}
	req.Header = incoming.Header.Clone()
	callCtx, cancel := context.WithTimeout(req.Context(), 300*time.Millisecond)
	defer cancel()
	req = req.WithContext(callCtx)
	return client.Do(req)
}
