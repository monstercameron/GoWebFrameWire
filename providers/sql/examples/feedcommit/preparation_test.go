package feedcommit

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgjob"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
)

func TestPrepareAndCheckApprovalAcrossPools(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	dsn := pgtest.DSN(t)
	poolA := openPool(t, ctx, dsn)
	poolB := openPool(t, ctx, dsn)
	for _, statement := range []string{
		pggrant.Schema, pgapproval.Schema, pgreplay.Schema,
		pgevent.HeadSchema, pgevent.EventSchema, pgjob.Schema, pgjob.DueIndex,
		`CREATE TABLE feed_posts (
			tenant text NOT NULL, feed_id text NOT NULL, post_id text NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, post_id)
		)`,
	} {
		if _, err := poolA.ExecContext(ctx, statement); err != nil {
			t.Fatalf("apply example schema: %v", err)
		}
	}
	const audience = "https://tools.example.test/mcp"
	serviceA, err := NewForAudience(poolA, audience)
	if err != nil {
		t.Fatal(err)
	}
	serviceB, err := NewForAudience(poolB, audience)
	if err != nil {
		t.Fatal(err)
	}
	defaultService, err := New(poolB)
	if err != nil {
		t.Fatal(err)
	}
	grants, err := pggrant.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	approvals, err := pgapproval.New(poolB)
	if err != nil {
		t.Fatal(err)
	}

	suffix := uniqueID(t)
	grant := pggrant.Grant{
		Tenant: "tenant-" + suffix, Subject: "subject-" + suffix, Issuer: "issuer",
		Audience: audience, ClientID: "agent-" + suffix, GrantID: "grant-" + suffix,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	revision, err := grants.Provision(ctx, grant, 0)
	if err != nil {
		t.Fatalf("provision delegated grant: %v", err)
	}
	principal := identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer, Audience: audience,
		ClientID: grant.ClientID, GrantID: grant.GrantID, Revision: revision,
		Delegated: true, Scopes: []string{"feed:write"}, ExpiresAt: grant.ExpiresAt,
	}
	post := Post{FeedID: "feed-" + suffix, Body: []byte("review this post")}
	operationID := "post-" + suffix
	reference, err := serviceA.Prepare(ctx, principal, operationID, post)
	if err != nil {
		t.Fatalf("prepare approval: %v", err)
	}
	if raw, err := base64.RawURLEncoding.Strict().DecodeString(reference); err != nil || len(raw) != 32 {
		t.Fatal("expected a canonical 32-byte approval reference")
	}
	if _, err := serviceB.CheckApproval(ctx, principal, reference, operationID, post); !errors.Is(err, pgapproval.ErrNotFound) {
		t.Fatalf("check pending approval = %v, want not found", err)
	}
	pending, input, err := approvals.Pending(ctx, reference)
	if err != nil {
		t.Fatalf("read pending approval: %v", err)
	}
	if pending.ExpiresAt.After(time.Now().Add(5*time.Minute)) || pending.ExpiresAt.After(principal.ExpiresAt) {
		t.Fatalf("approval expiry %v exceeds its lifetime bound", pending.ExpiresAt)
	}
	if err := approvals.Confirm(ctx, pending); err != nil {
		t.Fatalf("confirm approval: %v", err)
	}
	checked, err := serviceB.CheckApproval(ctx, principal, reference, operationID, post)
	if err != nil {
		t.Fatalf("check confirmed approval through second pool: %v", err)
	}
	if checked.ID != reference || checked.Key != pending.Key || checked.Digest != pending.Digest || checked.ExpiresAt != pending.ExpiresAt {
		t.Fatalf("checked approval = %+v, want confirmed binding %+v", checked, pending)
	}
	wantInput, err := canonicalPost(post)
	if err != nil || !bytes.Equal(input, wantInput) {
		t.Fatalf("pending canonical input = %q, want %q (encode error %v)", input, wantInput, err)
	}
	changed := post
	changed.Body = []byte("changed after review")
	if _, err := serviceB.CheckApproval(ctx, principal, reference, operationID, changed); !errors.Is(err, pgapproval.ErrNotFound) {
		t.Fatalf("check changed post = %v, want not found", err)
	}
	if _, err := serviceB.CheckApproval(ctx, principal, reference, "other-"+suffix, post); !errors.Is(err, pgapproval.ErrNotFound) {
		t.Fatalf("check changed operation ID = %v, want not found", err)
	}
	if _, err := defaultService.CheckApproval(ctx, principal, reference, operationID, post); err == nil {
		t.Fatal("default feed audience accepted an MCP audience principal")
	}
	otherAudience := "other-mcp"
	otherGrant := grant
	otherGrant.Audience = otherAudience
	if _, err := grants.Provision(ctx, otherGrant, 0); err != nil {
		t.Fatalf("provision other-audience grant: %v", err)
	}
	otherPrincipal := principal
	otherPrincipal.Audience = otherAudience
	otherService, err := NewForAudience(poolB, otherAudience)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherService.CheckApproval(ctx, otherPrincipal, reference, operationID, post); !errors.Is(err, pgapproval.ErrNotFound) {
		t.Fatalf("check approval across audience = %v, want not found", err)
	}
	otherTenantGrant := grant
	otherTenantGrant.Tenant = "other-tenant-" + suffix
	if _, err := grants.Provision(ctx, otherTenantGrant, 0); err != nil {
		t.Fatalf("provision other-tenant grant: %v", err)
	}
	otherTenantPrincipal := principal
	otherTenantPrincipal.Tenant = otherTenantGrant.Tenant
	if _, err := serviceB.CheckApproval(ctx, otherTenantPrincipal, reference, operationID, post); !errors.Is(err, pgapproval.ErrNotFound) {
		t.Fatalf("check approval across tenant = %v, want not found", err)
	}
	if _, err := grants.Revoke(ctx, principal, principal.Revision); err != nil {
		t.Fatalf("revoke delegated grant: %v", err)
	}
	if _, err := serviceB.CheckApproval(ctx, principal, reference, operationID, post); !errors.Is(err, pggrant.ErrConflict) {
		t.Fatalf("check after grant revocation = %v, want grant conflict", err)
	}
	if got := countFor(t, ctx, poolB, operationID); got != [3]int{} {
		t.Fatalf("preparation/check business effects = %v, want [0 0 0]", got)
	}
}
