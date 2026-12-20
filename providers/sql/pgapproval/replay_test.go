package pgapproval_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/pgtest"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgapproval"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pggrant"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgreplay"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestApprovedReplayAcrossPools(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	poolA, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := poolA.Close(); err != nil {
			t.Errorf("close pool A: %v", err)
		}
	})
	poolB, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := poolB.Close(); err != nil {
			t.Errorf("close pool B: %v", err)
		}
	})
	poolA.SetMaxOpenConns(4)
	poolB.SetMaxOpenConns(4)

	for _, schema := range []string{pggrant.Schema, pgapproval.Schema, pgreplay.Schema} {
		if _, err := poolA.ExecContext(ctx, schema); err != nil {
			t.Fatalf("apply explicit provider schema: %v", err)
		}
	}
	if _, err := poolA.ExecContext(ctx, `CREATE TABLE approved_writes (
		operation_id text PRIMARY KEY,
		payload bytea NOT NULL
	)`); err != nil {
		t.Fatalf("create application write table: %v", err)
	}

	grantA, err := pggrant.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	grantB, err := pggrant.New(poolB)
	if err != nil {
		t.Fatal(err)
	}
	approvalA, err := pgapproval.New(poolA)
	if err != nil {
		t.Fatal(err)
	}
	approvalB, err := pgapproval.New(poolB)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("rollback releases approval and replay claim", func(t *testing.T) {
		principal, approval, input := prepareApprovedWrite(t, ctx, grantA, approvalA)
		if _, err := resume(ctx, poolA, grantA, approvalA, principal, approval, input, true); !errors.Is(err, errRollbackRequested) {
			t.Fatalf("resume with forced rollback error = %v, want %v", err, errRollbackRequested)
		}
		if got, err := resume(ctx, poolB, grantB, approvalB, principal, approval, input, false); err != nil || got != "written" {
			t.Fatalf("resume after rollback = (%q, %v), want (written, nil)", got, err)
		}
		assertWriteCount(t, ctx, poolB, approval.Key.OperationID, 1)
	})

	t.Run("concurrent resume on two pools commits one write", func(t *testing.T) {
		principal, approval, input := prepareApprovedWrite(t, ctx, grantA, approvalA)
		start := make(chan struct{})
		results := make(chan resumeResult, 2)
		var wg sync.WaitGroup
		for i, provider := range []struct {
			pool     *sql.DB
			grant    *pggrant.Store
			approval *pgapproval.Store
		}{
			{poolA, grantA, approvalA},
			{poolB, grantB, approvalB},
		} {
			wg.Add(1)
			go func(i int, provider struct {
				pool     *sql.DB
				grant    *pggrant.Store
				approval *pgapproval.Store
			}) {
				defer wg.Done()
				<-start
				value, err := resume(ctx, provider.pool, provider.grant, provider.approval, principal, approval, input, false)
				results <- resumeResult{value: value, err: err}
			}(i, provider)
		}
		close(start)
		wg.Wait()
		close(results)
		written, replayed := 0, 0
		for result := range results {
			if result.err != nil {
				t.Fatalf("concurrent resume error: %v", result.err)
			}
			switch result.value {
			case "written":
				written++
			case "replayed":
				replayed++
			default:
				t.Fatalf("concurrent resume result = %q, want written or replayed", result.value)
			}
		}
		if written != 1 || replayed != 1 {
			t.Fatalf("concurrent results = (%d written, %d replayed), want (1, 1)", written, replayed)
		}
		assertWriteCount(t, ctx, poolA, approval.Key.OperationID, 1)
	})

	t.Run("lost response retry replays one committed write", func(t *testing.T) {
		principal, approval, input := prepareApprovedWrite(t, ctx, grantA, approvalA)
		if _, err := resume(ctx, poolA, grantA, approvalA, principal, approval, input, false); err != nil {
			t.Fatalf("first resume: %v", err)
		}
		got, err := resume(ctx, poolB, grantB, approvalB, principal, approval, input, false)
		if err != nil || got != "replayed" {
			t.Fatalf("retry after lost response = (%q, %v), want (replayed, nil)", got, err)
		}
		assertWriteCount(t, ctx, poolB, approval.Key.OperationID, 1)
	})

	t.Run("replay needs original unexpired approval", func(t *testing.T) {
		p, a, input := prepareApprovedWrite(t, ctx, grantA, approvalA)
		if _, err := resume(ctx, poolA, grantA, approvalA, p, a, input, false); err != nil {
			t.Fatal(err)
		}
		other := a
		other.ID = rand.Text()
		if _, err := resume(ctx, poolB, grantB, approvalB, p, other, input, false); err == nil {
			t.Fatal("replayed with substituted approval")
		}
		a.ExpiresAt = time.Now().Add(-time.Hour)
		if _, err := resume(ctx, poolB, grantB, approvalB, p, a, input, false); !errors.Is(err, errGrantDenied) {
			t.Fatalf("expired continuation got %v, want denial", err)
		}
		assertWriteCount(t, ctx, poolB, a.Key.OperationID, 1)
	})

	t.Run("revoked grant denies replay", func(t *testing.T) {
		principal, approval, input := prepareApprovedWrite(t, ctx, grantA, approvalA)
		if _, err := resume(ctx, poolA, grantA, approvalA, principal, approval, input, false); err != nil {
			t.Fatalf("initial resume: %v", err)
		}
		if _, err := grantA.Revoke(ctx, principal, principal.Revision); err != nil {
			t.Fatalf("revoke grant: %v", err)
		}
		if _, err := resume(ctx, poolB, grantB, approvalB, principal, approval, input, false); !errors.Is(err, errGrantDenied) {
			t.Fatalf("resume after revocation = %v, want %v", err, errGrantDenied)
		}
		assertWriteCount(t, ctx, poolB, approval.Key.OperationID, 1)
	})
}

var (
	errRollbackRequested = errors.New("test requested rollback")
	errGrantDenied       = errors.New("grant is not current")
)

type resumeResult struct {
	value string
	err   error
}

func prepareApprovedWrite(t *testing.T, ctx context.Context, grants *pggrant.Store, approvals *pgapproval.Store) (identity.Principal, pgapproval.Approval, []byte) {
	t.Helper()
	suffix := randomID(t)
	grant := pggrant.Grant{
		Tenant: "tenant-" + suffix, Subject: "subject-" + suffix, Issuer: "issuer",
		Audience: "feed", ClientID: "agent-" + suffix, GrantID: "grant-" + suffix,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	revision, err := grants.Provision(ctx, grant, 0)
	if err != nil || revision == 0 {
		t.Fatalf("provision grant = (%d, %v), want positive revision", revision, err)
	}
	principal := identity.Principal{
		Tenant: grant.Tenant, Subject: grant.Subject, Issuer: grant.Issuer,
		Audience: grant.Audience, ClientID: grant.ClientID, GrantID: grant.GrantID,
		Revision: revision, Delegated: true, ExpiresAt: grant.ExpiresAt,
	}
	input := []byte(`{"body":"reviewed ` + suffix + `"}`)
	key := rpc.ReplayKey{
		Application: "feed-app", Tenant: principal.Tenant, Issuer: principal.Issuer,
		Subject: principal.Subject, Client: principal.ClientID, Delegation: "agent",
		Method: "feed.Post", OperationID: "operation-" + suffix,
	}
	approval := pgapproval.Approval{
		ID: "approval-" + suffix, Key: key, GrantID: principal.GrantID,
		Revision: principal.Revision, Digest: rpc.ReplayDigest(input), ExpiresAt: time.Now().Add(10 * time.Minute),
	}
	if err := approvals.Prepare(ctx, approval, input); err != nil {
		t.Fatalf("prepare approval: %v", err)
	}
	if err := approvals.Confirm(ctx, approval); err != nil {
		t.Fatalf("confirm approval: %v", err)
	}
	return principal, approval, input
}

func resume(ctx context.Context, pool *sql.DB, grants *pggrant.Store, approvals *pgapproval.Store, principal identity.Principal, approval pgapproval.Approval, input []byte, rollback bool) (string, error) {
	// This read deliberately happens for every call, including replay lookup.
	revision, err := grants.Revision(ctx, principal)
	if err != nil {
		return "", err
	}
	if revision != principal.Revision || revision == 0 {
		return "", errGrantDenied
	}
	if approval.Digest != rpc.ReplayDigest(input) {
		return "", errors.New("approval input digest mismatch")
	}

	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	finished := false
	defer func() {
		if !finished {
			_ = tx.Rollback()
		}
	}()
	digest := rpc.ReplayDigest(input)
	out, err := pgreplay.New(tx).Claim(ctx, approval.Key, digest, time.Now().Add(time.Hour))
	if err != nil {
		return "", err
	}
	if err := pggrant.Lock(ctx, tx, principal); err != nil {
		return "", err
	}
	k := approval.Key
	if !principal.Delegated || k.Tenant != principal.Tenant || k.Issuer != principal.Issuer || k.Subject != principal.Subject ||
		k.Client != principal.ClientID || approval.Revision != principal.Revision || approval.GrantID != principal.GrantID ||
		!time.Now().Before(approval.ExpiresAt) || !time.Now().Before(principal.ExpiresAt) {
		return "", errGrantDenied
	}
	// A second approval for identical content must not unlock the first result.
	reference := rpc.ReplayDigest([]byte(approval.ID))
	switch out.State {
	case rpc.ReplayAcquired:
		if err := approvals.Consume(ctx, tx, approval); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO approved_writes (operation_id, payload) VALUES ($1, $2)`, approval.Key.OperationID, input); err != nil {
			return "", err
		}
		result := rpc.ReplayResult{
			Version: 1, Status: 201, PublicBytes: []byte("created"),
			GrantDigest: grantDigest(principal), ApprovalDigest: reference,
			ExpiresAt: time.Now().Add(time.Hour),
		}
		if err := out.Claim.Complete(ctx, result); err != nil {
			return "", err
		}
		if err := out.Claim.Commit(ctx); err != nil {
			return "", err
		}
		if rollback {
			if err := tx.Rollback(); err != nil {
				return "", err
			}
			finished = true
			return "", errRollbackRequested
		}
		if err := tx.Commit(); err != nil {
			return "", err
		}
		finished = true
		return "written", nil
	case rpc.ReplayReplayed:
		if out.Result == nil || !out.Result.Authorizes(grantDigest(principal), reference, time.Now()) {
			return "", errors.New("stored replay does not authorize current grant and approval")
		}
		if err := tx.Commit(); err != nil {
			return "", err
		}
		finished = true
		return "replayed", nil
	default:
		return "", fmt.Errorf("replay claim state %d is not executable", out.State)
	}
}

func grantDigest(principal identity.Principal) [32]byte {
	return rpc.ReplayDigest([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s\x00%s\x00%d", principal.Tenant, principal.Subject, principal.Issuer, principal.Audience, principal.ClientID, principal.GrantID, principal.Revision)))
}

func assertWriteCount(t *testing.T, ctx context.Context, pool *sql.DB, operationID string, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRowContext(ctx, `SELECT count(*) FROM approved_writes WHERE operation_id = $1`, operationID).Scan(&got); err != nil {
		t.Fatalf("count application writes: %v", err)
	}
	if got != want {
		t.Fatalf("application write count = %d, want %d", got, want)
	}
}

func randomID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}
