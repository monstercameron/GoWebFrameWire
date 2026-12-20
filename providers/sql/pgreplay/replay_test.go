package pgreplay

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

func TestSchemaAndLimits(t *testing.T) {
	if !strings.Contains(Schema, "CREATE TABLE wire_replay") {
		t.Fatalf("unexpected schema %q", Schema)
	}
	if MaxPublicBytes != 1<<20 || MaxRetention != 30*24*time.Hour {
		t.Fatalf("limits got (%d, %v), want (%d, %v)", MaxPublicBytes, MaxRetention, 1<<20, 30*24*time.Hour)
	}
	if _, err := New(nil).Claim(context.Background(), replayKey("nil"), rpc.ReplayDigest([]byte("p")), time.Now().Add(time.Minute)); err == nil {
		t.Fatal("got nil error for nil transaction")
	}
}

func TestPostgresReplayTransaction(t *testing.T) {
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("WIRE_POSTGRES_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	poolA, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = poolA.Close() })
	poolB, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = poolB.Close() })
	poolA.SetMaxOpenConns(4)
	poolB.SetMaxOpenConns(4)
	if _, err := poolA.ExecContext(ctx, Schema); err != nil {
		t.Fatal(err)
	}
	effectTable := "wire_replay_effect_" + randomOperationID(t)
	if _, err := poolA.ExecContext(ctx, "CREATE TABLE "+effectTable+" (operation_id text PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := poolB.ExecContext(context.Background(), "DROP TABLE "+effectTable); err != nil {
			t.Errorf("drop test-owned table: %v", err)
		}
	})

	t.Run("same key race across pools and reopened replay", func(t *testing.T) {
		key := replayKey(randomOperationID(t))
		digest := rpc.ReplayDigest([]byte("canonical request"))
		winnerTx, err := poolA.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		winner, err := New(winnerTx).Claim(ctx, key, digest, time.Now().Add(time.Minute))
		if err != nil || winner.State != rpc.ReplayAcquired {
			_ = winnerTx.Rollback()
			t.Fatalf("winner claim got (%v, %v), want acquired", winner.State, err)
		}
		if _, err := winnerTx.ExecContext(ctx, "INSERT INTO "+effectTable+" (operation_id) VALUES ($1)", key.OperationID); err != nil {
			_ = winnerTx.Rollback()
			t.Fatal(err)
		}

		loserDone := make(chan struct {
			out rpc.ReplayOutcome
			err error
		}, 1)
		go func() {
			tx, beginErr := poolB.BeginTx(ctx, nil)
			if beginErr != nil {
				loserDone <- struct {
					out rpc.ReplayOutcome
					err error
				}{err: beginErr}
				return
			}
			out, claimErr := New(tx).Claim(ctx, key, digest, time.Now().Add(time.Minute))
			if claimErr != nil {
				_ = tx.Rollback()
				loserDone <- struct {
					out rpc.ReplayOutcome
					err error
				}{err: claimErr}
				return
			}
			if err := tx.Commit(); err != nil {
				loserDone <- struct {
					out rpc.ReplayOutcome
					err error
				}{err: err}
				return
			}
			loserDone <- struct {
				out rpc.ReplayOutcome
				err error
			}{out: out}
		}()

		want := rpc.ReplayResult{
			Version: 3, Status: 201, PublicBytes: []byte("public receipt"),
			GrantDigest: rpc.ReplayDigest([]byte("grant")), ApprovalDigest: rpc.ReplayDigest([]byte("approval")),
			ExpiresAt: time.Now().Add(time.Hour),
		}
		if err := winner.Claim.Complete(ctx, want); err != nil {
			_ = winnerTx.Rollback()
			t.Fatal(err)
		}
		if err := winner.Claim.Commit(ctx); err != nil {
			_ = winnerTx.Rollback()
			t.Fatal(err)
		}
		if err := winnerTx.Commit(); err != nil {
			t.Fatalf("commit winning business transaction: %v", err)
		}
		loser := <-loserDone
		if loser.err != nil || loser.out.State != rpc.ReplayReplayed || loser.out.Result == nil {
			t.Fatalf("racing claim got (%v, %v), want replayed result", loser.out.State, loser.err)
		}
		if loser.out.Result.Version != want.Version || loser.out.Result.Status != want.Status ||
			string(loser.out.Result.PublicBytes) != string(want.PublicBytes) ||
			loser.out.Result.GrantDigest != want.GrantDigest || loser.out.Result.ApprovalDigest != want.ApprovalDigest {
			t.Fatalf("replayed result got %+v, want %+v", loser.out.Result, want)
		}
		if loser.out.Result.Authorizes(rpc.ReplayDigest([]byte("other")), want.ApprovalDigest, time.Now()) {
			t.Fatal("changed grant authorized")
		}
		if err := poolA.Close(); err != nil {
			t.Fatal(err)
		}
		poolA, err = postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("reopen PostgreSQL pool: %v", err)
		}
		poolA.SetMaxOpenConns(4)
		restartedTx, err := poolA.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		restarted, err := New(restartedTx).Claim(ctx, key, digest, time.Now().Add(time.Minute))
		if err != nil || restarted.State != rpc.ReplayReplayed || restarted.Result == nil || string(restarted.Result.PublicBytes) != string(want.PublicBytes) {
			_ = restartedTx.Rollback()
			t.Fatalf("reopened claim got (%v, %v), want persisted result", restarted.State, err)
		}
		if err := restartedTx.Rollback(); err != nil {
			t.Fatal(err)
		}
		var effectCount int
		if err := poolB.QueryRowContext(ctx, "SELECT count(*) FROM "+effectTable+" WHERE operation_id = $1", key.OperationID).Scan(&effectCount); err != nil || effectCount != 1 {
			t.Fatalf("committed business write got (%d, %v), want (1, nil)", effectCount, err)
		}
		checkTx, err := poolB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer checkTx.Rollback()
		if out, err := New(checkTx).Claim(ctx, key, rpc.ReplayDigest([]byte("changed request")), time.Now().Add(time.Minute)); err != nil || out.State != rpc.ReplayConflict {
			t.Fatalf("changed input claim got (%v, %v), want conflict", out.State, err)
		}
		if err := checkTx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Fatal(err)
		}
	})

	t.Run("rollback removes uncommitted claim and business write", func(t *testing.T) {
		key := replayKey(randomOperationID(t))
		digest := rpc.ReplayDigest([]byte("rollback request"))
		tx, err := poolA.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, err := New(tx).Claim(ctx, key, digest, time.Now().Add(time.Minute))
		if err != nil || out.State != rpc.ReplayAcquired {
			_ = tx.Rollback()
			t.Fatalf("claim got (%v, %v), want acquired", out.State, err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+effectTable+" (operation_id) VALUES ($1)", key.OperationID); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		var effectCount int
		if err := poolB.QueryRowContext(ctx, "SELECT count(*) FROM "+effectTable+" WHERE operation_id = $1", key.OperationID).Scan(&effectCount); err != nil || effectCount != 0 {
			t.Fatalf("rolled back business write got (%d, %v), want (0, nil)", effectCount, err)
		}
		reopen, err := poolB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer reopen.Rollback()
		again, err := New(reopen).Claim(ctx, key, digest, time.Now().Add(time.Minute))
		if err != nil || again.State != rpc.ReplayAcquired {
			t.Fatalf("claim after rollback got (%v, %v), want acquired", again.State, err)
		}
		if err := again.Claim.Complete(ctx, rpc.ReplayResult{Version: 3, Status: 200, PublicBytes: []byte("staged"), ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
			_ = reopen.Rollback()
			t.Fatal(err)
		}
		if err := again.Claim.Rollback(ctx); err != nil {
			_ = reopen.Rollback()
			t.Fatal(err)
		}
		if err := reopen.Commit(); err != nil {
			t.Fatal(err)
		}
		verify, err := poolA.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer verify.Rollback()
		released, err := New(verify).Claim(ctx, key, digest, time.Now().Add(time.Minute))
		if err != nil || released.State != rpc.ReplayAcquired {
			t.Fatalf("claim after staged rollback got (%v, %v), want acquired", released.State, err)
		}
	})
}

func replayKey(operationID string) rpc.ReplayKey {
	return rpc.ReplayKey{Application: "test-app", Tenant: "test-tenant", Issuer: "test-issuer", Subject: "test-subject", Client: "test-client", Delegation: "user", Method: "POST /write", OperationID: operationID}
}

func randomOperationID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}
