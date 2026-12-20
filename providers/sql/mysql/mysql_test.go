package mysql

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{
			name: "duplicate key",
			err:  &drivermysql.MySQLError{Number: 1062, Message: "duplicate"},
			want: sqlstore.ErrDuplicate,
		},
		{
			name: "lock wait timeout",
			err:  &drivermysql.MySQLError{Number: 1205, Message: "timeout"},
			want: sqlstore.ErrBusy,
		},
		{
			name: "deadlock",
			err:  &drivermysql.MySQLError{Number: 1213, Message: "deadlock"},
			want: sqlstore.ErrBusy,
		},
		{
			name: "wrapped duplicate key",
			err:  errors.Join(errors.New("query failed"), &drivermysql.MySQLError{Number: 1062}),
			want: sqlstore.ErrDuplicate,
		},
		{
			name: "cancellation is unchanged",
			err:  context.Canceled,
			want: context.Canceled,
		},
		{
			name: "deadline is unchanged",
			err:  context.DeadlineExceeded,
			want: context.DeadlineExceeded,
		},
		{
			name: "unrelated error is unchanged",
			err:  errors.New("other failure"),
			want: nil,
		},
		{
			name: "nil is unchanged",
			err:  nil,
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Classify(tt.err)
			if tt.want == nil {
				if got != tt.err {
					t.Fatalf("got %v, want original error %v", got, tt.err)
				}
				return
			}
			if !errors.Is(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestOpenRequiresDSN(t *testing.T) {
	got, err := Open(context.Background(), "")
	if err == nil {
		t.Fatal("got nil error, want missing DSN error")
	}
	if got != nil {
		t.Fatalf("got database %v, want nil", got)
	}
}

func TestOpenDoesNotExposeDSN(t *testing.T) {
	const marker = "mysql-dsn-secret-marker"
	dsn := "user:" + marker + "@tcp(127.0.0.1:1)/db?timeout=1ms"

	db, err := Open(context.Background(), dsn)
	if db != nil {
		_ = db.Close()
		t.Fatal("got database, want nil after failed connection check")
	}
	if err == nil {
		t.Fatal("got nil error, want failed connection check")
	}
	if strings.Contains(err.Error(), marker) {
		t.Fatalf("got error containing DSN marker %q", marker)
	}
}

func TestInterruptedTransactionRollsBackAndPoolRecovers(t *testing.T) {
	dsn := os.Getenv("WIRE_MYSQL_DSN")
	if dsn == "" {
		t.Skip("WIRE_MYSQL_DSN is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	killer, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open connection-killer pool: %v", err)
	}
	defer killer.Close()

	table := "wire_mysql_tx_recovery_" + randomSuffix(t)
	if _, err := db.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY) ENGINE=InnoDB"); err != nil {
		t.Fatalf("create dedicated InnoDB table: %v", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := killer.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS "+table); err != nil {
			t.Errorf("drop dedicated InnoDB table: %v", err)
		}
	}()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+table+" (id) VALUES (1)"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("insert transaction row: %v", err)
	}

	var connectionID int64
	if err := tx.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connectionID); err != nil {
		_ = tx.Rollback()
		t.Fatalf("read transaction connection ID: %v", err)
	}
	if _, err := killer.ExecContext(ctx, "KILL CONNECTION "+strconv.FormatInt(connectionID, 10)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("kill transaction connection: %v", err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("got nil commit error after killing connection, want interrupted transaction error")
	}

	var count int
	if err := killer.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil {
		t.Fatalf("count rows after interrupted transaction: %v", err)
	}
	if count != 0 {
		t.Fatalf("got %d rows after interrupted transaction, want 0", count)
	}

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping pool after interrupted transaction: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO "+table+" (id) VALUES (2)"); err != nil {
		t.Fatalf("reuse pool after interrupted transaction: %v", err)
	}
}

func randomSuffix(t *testing.T) string {
	t.Helper()

	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		t.Fatalf("generate dedicated table name: %v", err)
	}
	return hex.EncodeToString(bytes[:])
}
