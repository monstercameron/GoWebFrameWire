package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestInspectGatewayDocument(t *testing.T) {
	valid := `{"gateway":{"listen":"127.0.0.1:8080","hosts":{"one.example":{"target":"http://127.0.0.1:9001","readyURL":"http://127.0.0.1:9001/ready","maxInFlight":10}}}}`
	for _, tc := range []struct {
		name string
		doc  string
		want bool
	}{
		{name: "valid gateway", doc: valid, want: true},
		{name: "unknown gateway setting", doc: `{"gateway":{"listen":"127.0.0.1:8080","extra":true,"hosts":{"one.example":{"target":"http://127.0.0.1:9001","readyURL":"http://127.0.0.1:9001/ready","maxInFlight":10}}}}`},
		{name: "duplicate member", doc: `{"gateway":{"listen":"127.0.0.1:8080","listen":"127.0.0.1:8081","hosts":{"one.example":{"target":"http://127.0.0.1:9001","readyURL":"http://127.0.0.1:9001/ready","maxInFlight":10}}}}`},
		{name: "unbounded target path", doc: `{"gateway":{"listen":"127.0.0.1:8080","hosts":{"one.example":{"target":"http://127.0.0.1:9001/arbitrary","readyURL":"http://127.0.0.1:9001/ready","maxInFlight":10}}}}`},
		{name: "cross-origin readiness", doc: `{"gateway":{"listen":"127.0.0.1:8080","hosts":{"one.example":{"target":"http://127.0.0.1:9001","readyURL":"http://127.0.0.1:9002/ready","maxInFlight":10}}}}`},
		{name: "zero limiter", doc: `{"gateway":{"listen":"127.0.0.1:8080","hosts":{"one.example":{"target":"http://127.0.0.1:9001","readyURL":"http://127.0.0.1:9001/ready","maxInFlight":0}}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := inspectFWDocument([]byte(tc.doc))
			if (err == nil) != tc.want {
				t.Fatalf("inspectFWDocument() error = %v, want success %t", err, tc.want)
			}
			if tc.want && got.gateway == nil {
				t.Fatal("inspectFWDocument() did not retain gateway configuration")
			}
		})
	}
}

func TestGatewayConfigRoutesTwoHostsAndIsolatesReadiness(t *testing.T) {
	readyA := true
	backendA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" {
			if !readyA {
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = fmt.Fprint(w, "app-a")
	}))
	defer backendA.Close()
	backendB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = fmt.Fprint(w, "app-b")
	}))
	defer backendB.Close()

	newRoute := func(server *httptest.Server) gatewayHost {
		return gatewayHost{Target: server.URL, ReadyURL: server.URL + "/ready", MaxInFlight: 2}
	}
	cfg := &gatewayConfig{Listen: "127.0.0.1:8080", Hosts: map[string]gatewayHost{
		"a.example.test": newRoute(backendA),
		"b.example.test": newRoute(backendB),
	}}
	g, err := buildGateway(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := g.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	}()
	listener := httptest.NewServer(g.Handler())
	defer listener.Close()

	serve := func(host string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, listener.URL+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		response, err := listener.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, string(body)
	}
	if status, body := serve("a.example.test"); status != http.StatusOK || body != "app-a" {
		t.Fatalf("host a response = (%d, %q), want app-a", status, body)
	}
	if status, body := serve("b.example.test"); status != http.StatusOK || body != "app-b" {
		t.Fatalf("host b response = (%d, %q), want app-b", status, body)
	}
	readyA = false
	if status, _ := serve("a.example.test"); status != http.StatusServiceUnavailable {
		t.Fatalf("unready host a status = %d, want 503", status)
	}
	if status, body := serve("b.example.test"); status != http.StatusOK || body != "app-b" {
		t.Fatalf("healthy host b after host a failure = (%d, %q), want app-b", status, body)
	}
}

func TestGatewayConfigRejectsReadinessURLQuery(t *testing.T) {
	doc := `{"gateway":{"listen":"127.0.0.1:8080","hosts":{"app.example.test":{"target":"http://127.0.0.1:9090","readyURL":"http://127.0.0.1:9090/ready?secret=hidden","maxInFlight":4}}}}`
	if _, err := inspectFWDocument([]byte(doc)); err == nil {
		t.Fatal("inspectFWDocument() accepted a readiness URL with a query")
	}
}
