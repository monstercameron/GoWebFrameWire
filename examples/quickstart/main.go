package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/wire"
)

const audience = "wire-quickstart"

type auth struct {
	secret []byte
}

func (a auth) Authenticate(_ context.Context, credential identity.Credential, aud string) (identity.Principal, identity.Outcome) {
	if aud != audience {
		return identity.Principal{}, identity.Unauthenticated()
	}
	token := ""
	if value := credential.Header().Get("Authorization"); strings.HasPrefix(value, "Bearer ") {
		token = strings.TrimPrefix(value, "Bearer ")
	} else {
		for _, part := range strings.Split(credential.Header().Get("Cookie"), ";") {
			key, value, _ := strings.Cut(strings.TrimSpace(part), "=")
			if key == "wire_session" {
				token = value
				break
			}
		}
	}
	if token == "" || !equalToken(token, a.secret) {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return identity.Principal{Subject: "demo-user", Issuer: "wire-quickstart", Audience: audience, GrantID: "quickstart-session", Revision: 1, Scopes: []string{"greeting:read"}, ExpiresAt: time.Now().Add(8 * time.Hour)}, identity.Allow()
}

// sameString compares secrets in constant time so response timing does not
// reveal how much of a guess matched.
func sameString(got, want string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

// equalToken reports whether token is an unexpired session value signed with secret.
func equalToken(token string, secret []byte) bool {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	expires, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || time.Now().Unix() >= expires {
		return false
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
	signature, err := hex.DecodeString(parts[2])
	return err == nil && hmac.Equal(signature, mac.Sum(nil))
}

type greetingInput struct {
	Name string `json:"name"`
}

func newApplication() (http.Handler, *wire.Server, error) {
	secret := os.Getenv("APP_SESSION_SECRET")
	if len(secret) < 32 {
		return nil, nil, errors.New("APP_SESSION_SECRET must contain at least 32 characters")
	}
	password := os.Getenv("APP_DEMO_PASSWORD")
	if password == "" {
		return nil, nil, errors.New("APP_DEMO_PASSWORD is required")
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	registry := rpc.NewRegistry()
	greeting := rpc.Query[greetingInput, string](registry, "quickstart.greeting")
	server, err := wire.New(
		wire.WithLogger(logger),
		wire.WithDrainDelay(2*time.Second),
		wire.WithAuthenticator(audience, auth{secret: []byte(secret)}),
		wire.WithRegistry(registry),
		wire.WithProcedure(greeting, func(_ context.Context, in greetingInput) (string, error) {
			name := strings.TrimSpace(in.Name)
			if name == "" || len(name) > 80 {
				return "", errors.New("name must contain between 1 and 80 characters")
			}
			return "Hello, " + name + "!", nil
		}, func(_ context.Context, p identity.Principal) identity.Outcome {
			if p.Subject == "demo-user" {
				return identity.Allow()
			}
			return identity.Deny("")
		}),
	)
	if err != nil {
		return nil, nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/_fw/rpc/", server.Binding().HTTPHandler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.Handle("GET /readyz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !server.Status().Ready {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	mux.HandleFunc("POST /signin", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		if err := r.ParseForm(); err != nil || !sameString(r.Form.Get("username"), "demo") || !sameString(r.Form.Get("password"), password) {
			http.Error(w, "invalid username or password", http.StatusUnauthorized)
			return
		}
		cookie := sessionCookie(secret)
		http.SetCookie(w, &http.Cookie{Name: "wire_session", Value: cookie, Path: "/", HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode, Expires: time.Now().Add(8 * time.Hour)})
		w.WriteHeader(http.StatusNoContent)
	})
	operation, err := identity.NewOperation("quickstart.greeting")
	if err != nil {
		return nil, nil, err
	}
	protected, err := server.Protect(operation, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := identity.From(r.Context())
		if !ok {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		fmt.Fprintf(w, "signed in as %s", principal.Subject)
	}))
	if err != nil {
		return nil, nil, err
	}
	mux.Handle("GET /private", protected)
	return server.Wrap(mux), server, nil
}

func sessionCookie(secret string) string {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		panic(err)
	}
	value := hex.EncodeToString(nonce[:]) + "." + strconv.FormatInt(time.Now().Add(8*time.Hour).Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(value))
	return value + "." + hex.EncodeToString(mac.Sum(nil))
}

func main() {
	addr := os.Getenv("APP_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	handler, app, err := newApplication()
	if err != nil {
		slog.Error("configure server", "error", err)
		os.Exit(1)
	}
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 1 << 20}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	slog.Info("server starting", "addr", addr)
	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			slog.Error("server stopped", "error", err)
		}
		drain, cancel := context.WithTimeout(context.Background(), time.Second)
		if shutdownErr := app.Shutdown(drain); shutdownErr != nil {
			slog.Error("stop application", "error", shutdownErr)
		}
		cancel()
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := app.Shutdown(drain); err != nil {
			slog.Error("drain application", "error", err)
		}
		if err := srv.Shutdown(drain); err != nil {
			slog.Error("shutdown HTTP server", "error", err)
			_ = srv.Close()
		}
		<-errCh
	}
}
