package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
)

func TestOpenFileReopenAndForeignKeys(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database space.db")
	db, err := Open(context.Background(), path, 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE parent (id INTEGER PRIMARY KEY)`); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("close database after setup failure: %v", closeErr)
		}
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE child (parent_id INTEGER REFERENCES parent(id))`); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("close database after setup failure: %v", closeErr)
		}
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO child(parent_id) VALUES (9)`); err == nil {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("close database after unexpected insert: %v", closeErr)
		}
		t.Fatal("foreign key violation succeeded")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(context.Background(), path, 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM child`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("got child count %d, want 0", count)
	}
}

func TestOpenRejectsNonFileAndMissingParent(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"", ":memory:", "file:relative.db", "FILE:relative.db"} {
		if db, err := Open(context.Background(), path, 0); err == nil {
			if db != nil {
				if closeErr := db.Close(); closeErr != nil {
					t.Errorf("close unexpected database: %v", closeErr)
				}
			}
			t.Errorf("Open(%q) succeeded", path)
		}
	}
	path := filepath.Join(t.TempDir(), "missing", "database.db")
	if db, err := Open(context.Background(), path, 0); err == nil {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("close unexpected database: %v", closeErr)
		}
		t.Fatal("Open succeeded with a missing parent directory")
	}
}

func TestOpenHonorsCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "database.db"), time.Second)
	if !errors.Is(err, context.Canceled) {
		if db != nil {
			if closeErr := db.Close(); closeErr != nil {
				t.Errorf("close database after cancellation: %v", closeErr)
			}
		}
		t.Fatalf("got error %v, want context canceled", err)
	}
	if db != nil {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("close unexpected database: %v", closeErr)
		}
		t.Fatal("Open returned a pool after cancellation")
	}
}

func TestBusyClassificationAcrossPools(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database.db")
	dbA, err := Open(context.Background(), path, 35*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dbA.Close(); err != nil {
			t.Errorf("close first pool: %v", err)
		}
	})
	dbB, err := Open(context.Background(), path, 35*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dbB.Close(); err != nil {
			t.Errorf("close second pool: %v", err)
		}
	})
	if _, err := dbA.Exec(`CREATE TABLE records (id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	tx, err := dbA.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO records VALUES (1, 'held')`); err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			t.Errorf("rollback failed setup transaction: %v", rollbackErr)
		}
		t.Fatal(err)
	}
	_, writeErr := dbB.ExecContext(context.Background(), `INSERT INTO records VALUES (2, 'blocked')`)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(Classify(writeErr), sqlstore.ErrBusy) {
		t.Fatalf("got classified error %v, want ErrBusy", Classify(writeErr))
	}
	var count int
	if err := dbA.QueryRow(`SELECT count(*) FROM records`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("got record count %d, want 0 after rollback", count)
	}
}

func TestClassifyDuplicateAndUnchangedErrors(t *testing.T) {
	t.Parallel()
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "database.db"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})
	if _, err := db.Exec(`CREATE TABLE records (id INTEGER PRIMARY KEY, value TEXT UNIQUE)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO records VALUES (1, 'same')`); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO records VALUES (2, 'same')`)
	if !errors.Is(Classify(err), sqlstore.ErrDuplicate) {
		t.Fatalf("got classified error %v, want ErrDuplicate", Classify(err))
	}
	original := fmt.Errorf("outer: %w", sql.ErrNoRows)
	if got := Classify(original); got != original {
		t.Fatalf("got error %v, want the original error", got)
	}
}

func TestOpenBusyTimeoutAppliesToConnections(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "database.db")
	db, err := Open(context.Background(), path, 125*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(2)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close first connection: %v", err)
		}
	})
	conn2, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn2.Close(); err != nil {
			t.Errorf("close second connection: %v", err)
		}
	})
	var timeout int
	if err := conn.QueryRowContext(context.Background(), `PRAGMA busy_timeout`).Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if timeout != 125 {
		t.Fatalf("got busy timeout %d ms, want 125 ms", timeout)
	}
	if err := conn2.QueryRowContext(context.Background(), `PRAGMA busy_timeout`).Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if timeout != 125 {
		t.Fatalf("got second connection busy timeout %d ms, want 125 ms", timeout)
	}
}
