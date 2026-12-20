package migrate_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/fwmigrate"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/migrate"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/mysql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
)

// The disposable database must start without the ledger or the probe tables.
func TestServerLedger(t *testing.T) {
	if os.Getenv("WIRE_TEST_MIGRATIONS") != "1" {
		t.Skip("requires disposable databases")
	}
	for _, engine := range []sqlstore.Engine{sqlstore.PostgreSQL, sqlstore.MySQL} {
		t.Run(string(engine), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var pool *sql.DB
			var err error
			var dsn string
			if engine == sqlstore.PostgreSQL {
				dsn = os.Getenv("WIRE_POSTGRES_DSN")
				pool, err = postgres.Open(ctx, dsn)
			} else {
				dsn = os.Getenv("WIRE_MYSQL_DSN")
				pool, err = mysql.Open(ctx, dsn)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			steps := []migrate.Step{
				{Version: 1, Name: "init_probe", SQL: "CREATE TABLE wire_ddl_probe (id INTEGER PRIMARY KEY)"},
				{Version: 2, Name: "expand_probe", SQL: "ALTER TABLE wire_ddl_probe ADD detail VARCHAR(16)"},
				{Version: 3, Name: "contract_probe", SQL: "ALTER TABLE wire_ddl_probe DROP COLUMN detail"},
			}
			// Use the same disposable database to prove that the adapter and
			// the application's migration library agree on the applied prefix.
			data := []byte(`{"engine":"` + string(engine) + `","steps":[{"version":1,"name":"init_probe","sql":"CREATE TABLE wire_ddl_probe (id INTEGER PRIMARY KEY)"}]}`)
			for range 2 {
				if err := fwmigrate.Apply(ctx, data, dsn); err != nil {
					t.Fatalf("apply via fw adapter: %v", err)
				}
			}
			for _, n := range []int{1, 1, 2, 3, 3} {
				if err := migrate.Apply(ctx, pool, engine, steps[:n]); err != nil {
					t.Fatalf("apply through %d: %v", n, err)
				}
			}
			changed := append([]migrate.Step(nil), steps...)
			changed[0].SQL += " "
			if err := migrate.Apply(ctx, pool, engine, changed); err == nil {
				t.Fatal("changed checksum accepted")
			}
			lock, err := pool.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Close()
			var held bool
			lockSQL := "SELECT GET_LOCK('wire_schema_migrations',0)"
			unlockSQL := "SELECT RELEASE_LOCK('wire_schema_migrations')"
			if engine == sqlstore.PostgreSQL {
				lockSQL = "SELECT pg_try_advisory_lock(1735860234, 1)"
				unlockSQL = "SELECT pg_advisory_unlock(1735860234, 1)"
			}
			if err := lock.QueryRowContext(ctx, lockSQL).Scan(&held); err != nil || !held {
				t.Fatalf("hold lock: %v %v", held, err)
			}
			if err := migrate.Apply(ctx, pool, engine, steps); !errors.Is(err, sqlstore.ErrBusy) {
				t.Fatalf("competing runner got %v", err)
			}
			if err := lock.QueryRowContext(ctx, unlockSQL).Scan(&held); err != nil || !held {
				t.Fatalf("unlock: %v %v", held, err)
			}
			bad := append(steps, migrate.Step{Version: 4, Name: "interrupted", SQL: "ALTER TABLE wire_missing_table ADD value_col INTEGER"})
			if err := migrate.Apply(ctx, pool, engine, bad); err == nil {
				t.Fatal("invalid DDL succeeded")
			}
			var dirty int
			if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM wire_schema_migrations WHERE dirty=TRUE").Scan(&dirty); err != nil {
				t.Fatal(err)
			}
			if engine == sqlstore.MySQL {
				if dirty != 1 {
					t.Fatalf("got %d dirty rows, want 1", dirty)
				}
				if err := migrate.Apply(ctx, pool, engine, steps); err == nil {
					t.Fatal("ignored dirty record")
				}
			} else if dirty != 0 {
				t.Fatal("transactional DDL left dirty entry")
			}
		})
	}
}
