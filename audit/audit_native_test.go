//go:build !js || !wasm

package audit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/authctx"
)

type sinkFunc func(context.Context, Event) error

func (f sinkFunc) Record(ctx context.Context, event Event) error { return f(ctx, event) }

func TestBeforeAcknowledgesBeforeEffect(t *testing.T) {
	op, err := identity.NewOperation("feed.post.write")
	if err != nil {
		t.Fatal(err)
	}
	ctx := app.WithRequestID(verifiedContext(), "req-syn-0007")
	var order []string
	sink := sinkFunc(func(_ context.Context, got Event) error {
		order = append(order, "audit")
		if got.Operation != op.Name() || got.Subject != "user-alice" || got.Tenant != "tenant-north" || got.RequestID != "req-syn-0007" || got.Outcome != "attempt" {
			t.Errorf("event = %+v, want safe operation and actor fields", got)
		}
		return nil
	})
	if err := Before(ctx, op, sink, func(context.Context) error {
		order = append(order, "effect")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(order), "[audit effect]"; got != want {
		t.Errorf("call order = %q, want %q", got, want)
	}
}

func TestSlogSinkRecordsSafeAuditFieldsWithoutCredentials(t *testing.T) {
	var output bytes.Buffer
	sink := SlogSink{Logger: slog.New(slog.NewJSONHandler(&output, nil))}
	ctx := context.Background()
	op := mustOperation(t)
	if err := RecordDenied(ctx, op, sink); err != nil {
		t.Fatal(err)
	}
	if err := Before(verifiedContext(), op, sink, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := sink.Record(ctx, Event{
		Operation: op.Name(), Subject: "SYN_TOKEN_001", Tenant: "SYN_COOKIE_002",
		ClientID: "SYN_BEARER_003", RequestID: "req-syn-0009", Outcome: "attempt",
	}); err != nil {
		t.Fatal(err)
	}
	got := output.String()
	for _, want := range []string{`"outcome":"denied"`, `"outcome":"attempt"`, `"operation":"feed.post.write"`} {
		if !strings.Contains(got, want) {
			t.Errorf("audit output missing %q: %s", want, got)
		}
	}
	for _, forbidden := range []string{"SYN_TOKEN_001", "SYN_COOKIE_002", "SYN_BEARER_003", "Authorization", "Cookie"} {
		if strings.Contains(got, forbidden) {
			t.Errorf("audit output contains %q: %s", forbidden, got)
		}
	}
}

func TestBeforeSinkFailureBlocksEffect(t *testing.T) {
	op := mustOperation(t)
	providerErr := errors.New("SYN_PROVIDER_DETAIL")
	effectCalled := false
	err := Before(verifiedContext(), op, sinkFunc(func(context.Context, Event) error { return providerErr }), func(context.Context) error {
		effectCalled = true
		return nil
	})
	if !errors.Is(err, providerErr) {
		t.Errorf("error = %v, want wrapped sink failure", err)
	}
	if strings.Contains(err.Error(), "SYN_PROVIDER_DETAIL") {
		t.Error("returned error exposed provider detail")
	}
	if effectCalled {
		t.Error("effect ran after audit sink failure")
	}
}

func TestBeforeCancellationBlocksSinkAndEffect(t *testing.T) {
	op := mustOperation(t)
	ctx, cancel := context.WithCancel(verifiedContext())
	cancel()
	sinkCalled, effectCalled := false, false
	err := Before(ctx, op, sinkFunc(func(context.Context, Event) error {
		sinkCalled = true
		return nil
	}), func(context.Context) error {
		effectCalled = true
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", err)
	}
	if sinkCalled || effectCalled {
		t.Errorf("sink/effect called = %v/%v, want false/false", sinkCalled, effectCalled)
	}
}

func TestBeforeCancellationAfterAcknowledgementBlocksEffect(t *testing.T) {
	op := mustOperation(t)
	ctx, cancel := context.WithCancel(verifiedContext())
	defer cancel()
	effectCalled := false
	err := Before(ctx, op, sinkFunc(func(context.Context, Event) error {
		cancel()
		return nil
	}), func(context.Context) error {
		effectCalled = true
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", err)
	}
	if effectCalled {
		t.Error("effect ran after context was canceled during acknowledgement")
	}
}

func TestBeforeRejectsInvalidActor(t *testing.T) {
	op := mustOperation(t)
	ctx := authctx.With(context.Background(), identity.Principal{
		Issuer: "issuer", Subject: "subject", Tenant: "tenant", ExpiresAt: time.Now().Add(time.Hour),
	})
	var effectCalled bool
	err := Before(ctx, op, sinkFunc(func(context.Context, Event) error { return nil }), func(context.Context) error {
		effectCalled = true
		return nil
	})
	if err == nil {
		t.Fatal("error = nil, want unauthenticated actor")
	}
	if effectCalled {
		t.Error("effect ran for incomplete verified actor")
	}
}

func TestBeforeEventRedactsUnneededIdentityAndUnsafeRequestID(t *testing.T) {
	op := mustOperation(t)
	ctx := app.WithRequestID(verifiedContext(), "req?email=SYN_EMAIL_001")
	ctx = authctx.With(ctx, identity.Principal{
		Issuer: "issuer.test", Subject: "user-alice", Tenant: "tenant-north", ClientID: "assistant-demo",
		Audience: "app", GrantID: "SYN_GRANT_001", Scopes: []string{"SYN_SCOPE_001"},
		ExpiresAt: time.Now().Add(time.Hour),
	})
	var event Event
	err := Before(ctx, op, sinkFunc(func(_ context.Context, got Event) error { event = got; return nil }), func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if event.RequestID != "" {
		t.Errorf("request ID = %q, want omitted unsafe value", event.RequestID)
	}
	serialized := fmt.Sprintf("%+v", event)
	for _, forbidden := range []string{"SYN_EMAIL_001", "SYN_GRANT_001", "SYN_SCOPE_001"} {
		if strings.Contains(serialized, forbidden) {
			t.Errorf("event exposed %q: %s", forbidden, serialized)
		}
	}
}

func TestExpiryDuringAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		err := Before(verifiedContext(), mustOperation(t), sinkFunc(func(context.Context, Event) error {
			<-time.After(time.Hour)
			return nil
		}), func(context.Context) error {
			t.Fatal("effect ran after credential expiry")
			return nil
		})
		if err == nil {
			t.Fatal("expired principal accepted")
		}
	})
}

func verifiedContext() context.Context {
	return authctx.With(context.Background(), identity.Principal{
		Issuer: "https://id.example.test/", Subject: "user-alice", Tenant: "tenant-north",
		Audience: "https://feed.example.test/app", ClientID: "assistant-demo", ExpiresAt: time.Now().Add(time.Hour),
	})
}

func mustOperation(t *testing.T) identity.Operation {
	t.Helper()
	op, err := identity.NewOperation("feed.post.write")
	if err != nil {
		t.Fatal(err)
	}
	return op
}
