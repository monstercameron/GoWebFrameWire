//go:build !js || !wasm

package operator

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type activityAuthenticator struct{ principal identity.Principal }

func (a activityAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return a.principal, identity.Allow()
}

type activityDelegator struct{ principal identity.Principal }

func (d activityDelegator) Delegate(context.Context, identity.Principal, string) (identity.Principal, identity.Outcome) {
	return d.principal, identity.Allow()
}

func delegatedActivityContext(t *testing.T, tenant string) context.Context {
	t.Helper()
	now := time.Now()
	principal := identity.Principal{
		Subject: "subject-" + tenant, ClientID: "client-" + tenant, Tenant: tenant,
		Issuer: "issuer-test", Audience: "activity-test", GrantID: "grant-" + tenant, ExpiresAt: now.Add(time.Hour),
	}
	child := principal
	child.ExpiresAt = now.Add(30 * time.Minute)
	server, err := wire.New(
		wire.WithAuthenticator("activity-test", activityAuthenticator{principal: principal}),
		wire.WithDelegator(activityDelegator{principal: child}),
	)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := identity.NewCredential(http.Header{"Authorization": {"Bearer test"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := server.Authenticate(context.Background(), credential, "activity-test")
	if err != nil {
		t.Fatal(err)
	}
	ctx, err = server.Delegate(ctx, principal.GrantID)
	if err != nil {
		t.Fatal(err)
	}
	return app.WithRequestID(ctx, "req-"+tenant)
}

func TestActivityBoundsAndFiltersBeforeLimit(t *testing.T) {
	for _, capacity := range []int{0, -1, maxActivityCapacity + 1} {
		if activity, err := NewActivity(capacity); err == nil || activity != nil {
			t.Fatalf("NewActivity(%d) = %v, %v; want nil and error", capacity, activity, err)
		}
	}
	activity, err := NewActivity(3)
	if err != nil {
		t.Fatal(err)
	}
	op, err := identity.NewOperation("feed.read")
	if err != nil {
		t.Fatal(err)
	}
	for _, tenant := range []string{"tenant-a", "tenant-b", "tenant-a", "tenant-b"} {
		if err := activity.Record(delegatedActivityContext(t, tenant), op, ActivitySuccess); err != nil {
			t.Fatal(err)
		}
	}
	got := activity.Recent("tenant-a", 1)
	if len(got) != 1 || got[0].Tenant != "tenant-a" || got[0].Subject != "subject-tenant-a" {
		t.Fatalf("Recent tenant-a = %+v, want newest matching tenant-a entry", got)
	}
	all := activity.Recent("tenant-a", 10)
	if len(all) != 1 || all[0].Operation != "feed.read" || all[0].Outcome != ActivitySuccess || all[0].RequestID != "req-tenant-a" || all[0].RecordedAt.IsZero() {
		t.Fatalf("Recent tenant-a entries = %+v, want retained safe summary", all)
	}
	got[0].Subject = "changed"
	if again := activity.Recent("tenant-a", 1); again[0].Subject != "subject-tenant-a" {
		t.Fatalf("stored subject changed through returned slice: %+v", again[0])
	}
	if entries := activity.Recent("tenant-b", 10); len(entries) != 2 {
		t.Fatalf("Recent tenant-b length = %d, want 2", len(entries))
	}
}

func TestActivityRequiresVerifiedDelegationAndBoundedValues(t *testing.T) {
	activity, err := NewActivity(2)
	if err != nil {
		t.Fatal(err)
	}
	op, err := identity.NewOperation("feed.read")
	if err != nil {
		t.Fatal(err)
	}
	ctx := delegatedActivityContext(t, "tenant-a")
	var empty Activity
	if err := empty.Record(ctx, op, ActivitySuccess); err == nil {
		t.Fatal("zero value accepted an activity")
	}
	if err := activity.Record(context.Background(), op, ActivitySuccess); err == nil {
		t.Fatal("Record without identity succeeded")
	}
	if err := activity.Record(ctx, op, ActivityOutcome("caller supplied payload")); err == nil {
		t.Fatal("Record with arbitrary outcome succeeded")
	}
	if err := activity.Record(app.WithRequestID(ctx, "bad request id"), op, ActivitySuccess); err == nil {
		t.Fatal("Record with unsafe request ID succeeded")
	}
	tooLong, err := identity.NewOperation(strings.Repeat("x", maxActivityOpBytes+1))
	if err != nil {
		t.Fatal(err)
	}
	if err := activity.Record(ctx, tooLong, ActivitySuccess); err == nil {
		t.Fatal("Record with oversized operation succeeded")
	}
	if got := activity.Recent("tenant-a", 5); len(got) != 0 {
		t.Fatalf("invalid records were stored: %+v", got)
	}
}

func TestActivityConcurrentRecordAndRecent(t *testing.T) {
	activity, err := NewActivity(32)
	if err != nil {
		t.Fatal(err)
	}
	op, err := identity.NewOperation("feed.read")
	if err != nil {
		t.Fatal(err)
	}
	ctx := delegatedActivityContext(t, "tenant-a")
	const workers, records = 8, 100
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range records {
				if err := activity.Record(ctx, op, ActivitySuccess); err != nil {
					t.Errorf("Record() error = %v", err)
					return
				}
				_ = activity.Recent("tenant-a", 8)
			}
		}()
	}
	wg.Wait()
	if got := activity.Recent("tenant-a", maxActivityCapacity); len(got) != 32 {
		t.Fatalf("retained entries = %d, want capacity 32", len(got))
	}
}
