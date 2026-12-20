package migrate_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/migrate"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/sqlite"
)

func TestApplyLifecycleAndReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "database.db")
	db := openSQLite(t, ctx, path)

	steps := []migrate.Step{
		{Version: 1, Name: "create_posts", SQL: `CREATE TABLE posts (id INTEGER PRIMARY KEY)`},
	}
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); err != nil {
		t.Fatalf("first apply: %v", err)
	}
	assertLedger(t, db, []migrate.Step{steps[0]})
	assertTable(t, db, "posts", true)

	steps = append(steps, migrate.Step{
		Version: 2,
		Name:    "add_title",
		SQL:     `ALTER TABLE posts ADD COLUMN title TEXT`,
	})
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); err != nil {
		t.Fatalf("upgrade apply: %v", err)
	}
	assertLedger(t, db, steps)
	assertColumn(t, db, "posts", "title", true)

	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); err != nil {
		t.Fatalf("repeated apply: %v", err)
	}
	assertLedger(t, db, steps)
	closeSQLite(t, db)

	db = openSQLite(t, ctx, path)
	assertLedger(t, db, steps)
	assertTable(t, db, "posts", true)
	assertColumn(t, db, "posts", "title", true)
}

func TestApplyRejectsChecksumMismatch(t *testing.T) {
	ctx := context.Background()
	db := openSQLite(t, ctx, filepath.Join(t.TempDir(), "database.db"))
	original := []migrate.Step{{Version: 1, Name: "create_posts", SQL: `CREATE TABLE posts (id INTEGER PRIMARY KEY)`}}
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, original); err != nil {
		t.Fatalf("initial apply: %v", err)
	}

	changed := []migrate.Step{{Version: 1, Name: original[0].Name, SQL: `CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT)`}}
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, changed); err == nil {
		t.Fatal("got nil error for changed migration checksum, want an error")
	}
	assertLedger(t, db, original)
	assertColumn(t, db, "posts", "title", false)
}

func TestApplyRollsBackDDLAndLedger(t *testing.T) {
	ctx := context.Background()
	db := openSQLite(t, ctx, filepath.Join(t.TempDir(), "database.db"))
	steps := []migrate.Step{
		{Version: 1, Name: "create_posts", SQL: `CREATE TABLE posts (id INTEGER PRIMARY KEY)`},
		{Version: 2, Name: "invalid_statement", SQL: `CREATE TABL broken (id INTEGER)`},
	}
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); err == nil {
		t.Fatal("got nil error for invalid migration, want an error")
	}
	assertTable(t, db, "posts", false)
	assertLedger(t, db, nil)
}

func TestApplyWriterContentionCanRetry(t *testing.T) {
	ctx := context.Background()
	db := openSQLite(t, ctx, filepath.Join(t.TempDir(), "database.db"))
	db.SetMaxOpenConns(2)
	lockConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := lockConn.Close(); err != nil {
			t.Errorf("close lock connection: %v", err)
		}
	}()
	if _, err := lockConn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		t.Fatalf("begin immediate: %v", err)
	}
	lockHeld := true
	defer func() {
		if lockHeld {
			if _, err := lockConn.ExecContext(context.Background(), `ROLLBACK`); err != nil {
				t.Errorf("release immediate transaction: %v", err)
			}
		}
	}()

	steps := []migrate.Step{{Version: 1, Name: "create_posts", SQL: `CREATE TABLE posts (id INTEGER PRIMARY KEY)`}}
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); err == nil {
		t.Fatal("got nil error while another connection held the SQLite writer lock, want an error")
	}
	assertLedger(t, db, nil)
	assertTable(t, db, "posts", false)

	if _, err := lockConn.ExecContext(ctx, `ROLLBACK`); err != nil {
		t.Fatalf("release writer lock: %v", err)
	}
	lockHeld = false
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); err != nil {
		t.Fatalf("retry after writer lock release: %v", err)
	}
	assertLedger(t, db, steps)
	assertTable(t, db, "posts", true)
}

func TestApplyCancellation(t *testing.T) {
	db := openSQLite(t, context.Background(), filepath.Join(t.TempDir(), "database.db"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	steps := []migrate.Step{{Version: 1, Name: "create_posts", SQL: `CREATE TABLE posts (id INTEGER PRIMARY KEY)`}}
	if err := migrate.Apply(ctx, db, sqlstore.SQLite, steps); !errors.Is(err, context.Canceled) {
		t.Fatalf("got error %v, want context.Canceled", err)
	}
	assertLedger(t, db, nil)
	assertTable(t, db, "posts", false)
}

func openSQLite(t *testing.T, ctx context.Context, path string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(ctx, path, 0)
	if err != nil {
		t.Fatalf("open SQLite database: %v", err)
	}
	t.Cleanup(func() { closeSQLite(t, db) })
	return db
}

func closeSQLite(t *testing.T, db *sql.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Errorf("close SQLite database: %v", err)
	}
}

func assertLedger(t *testing.T, db *sql.DB, steps []migrate.Step) {
	t.Helper()
	var exists int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'wire_schema_migrations'`).Scan(&exists); err != nil {
		t.Fatalf("check migration ledger table: %v", err)
	}
	if exists == 0 {
		if len(steps) == 0 {
			return
		}
		t.Fatal("migration ledger table is absent")
	}
	rows, err := db.Query(`SELECT version, name, checksum, dirty FROM wire_schema_migrations ORDER BY version`)
	if err != nil {
		t.Fatalf("read migration ledger: %v", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close migration ledger rows: %v", err)
		}
	}()
	for i, step := range steps {
		if !rows.Next() {
			t.Fatalf("got %d ledger entries, want at least %d", i, len(steps))
		}
		var version int
		var name, checksum string
		var dirty bool
		if err := rows.Scan(&version, &name, &checksum, &dirty); err != nil {
			t.Fatalf("scan migration ledger: %v", err)
		}
		if version != step.Version || name != step.Name || checksum != step.Checksum() || dirty {
			t.Errorf("got ledger entry (%d, %q, %q, dirty=%t), want (%d, %q, %q, dirty=false)", version, name, checksum, dirty, step.Version, step.Name, step.Checksum())
		}
	}
	if rows.Next() {
		t.Fatal("got extra migration ledger entries")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate migration ledger: %v", err)
	}
}

func assertTable(t *testing.T, db *sql.DB, name string, want bool) {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&count); err != nil {
		t.Fatalf("check table %q: %v", name, err)
	}
	if got := count == 1; got != want {
		t.Fatalf("got table %q present=%t, want %t", name, got, want)
	}
}

func assertColumn(t *testing.T, db *sql.DB, table, column string, want bool) {
	t.Helper()
	rows, err := db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		t.Fatalf("inspect table %q: %v", table, err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close table info rows: %v", err)
		}
	}()
	var found bool
	for rows.Next() {
		var cid int
		var name, typ string
		var notNull, primaryKey int
		var defaultValue sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &primaryKey); err != nil {
			t.Fatalf("scan table info: %v", err)
		}
		found = found || name == column
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate table info: %v", err)
	}
	if found != want {
		t.Fatalf("got column %q in table %q=%t, want %t", column, table, found, want)
	}
}
