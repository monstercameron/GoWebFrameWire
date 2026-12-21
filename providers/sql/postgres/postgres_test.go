package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		code string
		want error
	}{
		{name: "duplicate", code: "23505", want: sqlstore.ErrDuplicate},
		{name: "serialization conflict", code: "40001", want: sqlstore.ErrBusy},
		{name: "deadlock", code: "40P01", want: sqlstore.ErrBusy},
		{name: "lock unavailable", code: "55P03", want: sqlstore.ErrBusy},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Classify(&pgconn.PgError{Code: tc.code})
			if !errors.Is(got, tc.want) {
				t.Fatalf("errors.Is(got, want) = false for %v", tc.want)
			}
			var pgErr *pgconn.PgError
			if !errors.As(got, &pgErr) || pgErr.Code != tc.code {
				t.Fatalf("got %v, want wrapped PostgreSQL error with code %s", got, tc.code)
			}
		})
	}
}

func TestClassifyPreservesOtherErrors(t *testing.T) {
	for _, err := range []error{
		nil,
		context.Canceled,
		context.DeadlineExceeded,
		errors.New("application error"),
		&pgconn.PgError{Code: "22012"},
	} {
		if got := Classify(err); got != err {
			t.Errorf("got %v, want unchanged error %v", got, err)
		}
	}
}

func TestOpenRequiresDSN(t *testing.T) {
	got, err := Open(context.Background(), "")
	if got != nil || err == nil {
		t.Fatalf("got (%v, %v), want (nil, error)", got, err)
	}
}

func TestOpenDoesNotExposeDSN(t *testing.T) {
	dsn := "postgres://user:secret@127.0.0.1:1/not-a-database?sslmode=disable"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := Open(ctx, dsn)
	if err == nil {
		t.Fatal("got nil error, want connection failure")
	}
	if strings.Contains(err.Error(), dsn) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error exposed connection credentials: %v", err)
	}
}

func TestConnectionLossRollsBackAndPoolRecovers(t *testing.T) {
	dsn := os.Getenv("WIRE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("WIRE_POSTGRES_DSN is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	primary, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	admin, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	table := "wire_postgres_loss_" + hex.EncodeToString(suffix[:])
	if _, err := primary.ExecContext(ctx, "CREATE TABLE "+table+" (value integer NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = primary.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+table)
	})

	tx, err := primary.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+table+" (value) VALUES (1)"); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	var backendPID int
	if err := tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&backendPID); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	var terminated bool
	if err := admin.QueryRowContext(ctx, "SELECT pg_terminate_backend($1)", backendPID).Scan(&terminated); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if !terminated {
		_ = tx.Rollback()
		t.Fatal("pg_terminate_backend returned false")
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("got nil commit error after terminating transaction backend")
	}

	recoveryStarted := time.Now()
	var count int
	query := fmt.Sprintf("SELECT count(*) FROM %s", table)
	if err := primary.QueryRowContext(ctx, query).Scan(&count); err != nil {
		t.Fatalf("pool query after backend loss failed: %v", err)
	}
	recoveryElapsed := time.Since(recoveryStarted)
	t.Logf("PostgreSQL pool recovery after terminated backend: %s", recoveryElapsed)
	if recoveryElapsed > time.Minute {
		t.Fatalf("pool recovery took %s, want <= 1m", recoveryElapsed)
	}
	if count != 0 {
		t.Fatalf("got %d committed rows, want 0 after rollback", count)
	}
	var one int
	if err := primary.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("pool reuse got (%d, %v), want (1, nil)", one, err)
	}
}
