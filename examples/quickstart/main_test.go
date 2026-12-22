package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestQuickstartHTTPFlowAndShutdown(t *testing.T) {
	t.Setenv("APP_SESSION_SECRET", strings.Repeat("s", 40))
	t.Setenv("APP_DEMO_PASSWORD", "correct-horse")
	handler, app, err := newApplication()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(listener) }()
	client := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	base := "http://" + listener.Addr().String()
	request := func(method, path, contentType, body string, cookie *http.Cookie) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if method == http.MethodPost && cookie != nil {
			req.Header.Set("Origin", base)
		}
		if cookie != nil {
			req.AddCookie(cookie)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	check := func(resp *http.Response, want int) {
		t.Helper()
		defer resp.Body.Close()
		if resp.StatusCode != want {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d, want %d; body=%s", resp.StatusCode, want, b)
		}
	}
	check(request(http.MethodGet, "/healthz", "", "", nil), http.StatusNoContent)
	check(request(http.MethodGet, "/readyz", "", "", nil), http.StatusNoContent)
	check(request(http.MethodGet, "/private", "", "", nil), http.StatusUnauthorized)
	form := url.Values{"username": {"demo"}, "password": {"correct-horse"}}
	response := request(http.MethodPost, "/signin", "application/x-www-form-urlencoded", form.Encode(), nil)
	if response.StatusCode != http.StatusNoContent {
		response.Body.Close()
		t.Fatalf("sign-in status = %d, want 204", response.StatusCode)
	}
	cookies := response.Cookies()
	response.Body.Close()
	if len(cookies) != 1 || cookies[0].Name != "wire_session" || !cookies[0].HttpOnly || !cookies[0].Secure {
		t.Fatalf("sign-in cookies = %#v, want secure HttpOnly session cookie", cookies)
	}
	check(request(http.MethodGet, "/private", "", "", cookies[0]), http.StatusOK)
	input, _ := json.Marshal(greetingInput{Name: "Ari"})
	response = request(http.MethodPost, "/_fw/rpc/quickstart.greeting", "application/json", string(input), cookies[0])
	if response.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(response.Body)
		response.Body.Close()
		t.Fatalf("RPC status = %d, want 200; body=%s", response.StatusCode, b)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || !strings.Contains(string(body), "Hello, Ari!") {
		t.Fatalf("RPC body = %q, want greeting; read error=%v", body, err)
	}
	if err := app.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != http.ErrServerClosed {
		t.Fatalf("Serve error = %v, want ErrServerClosed", err)
	}
}
