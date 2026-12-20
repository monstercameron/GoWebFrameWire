package migrate

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
)

const ledger = `CREATE TABLE IF NOT EXISTS wire_schema_migrations (
	version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL,
	checksum CHAR(64) NOT NULL, dirty BOOLEAN NOT NULL
)`

// Apply runs reviewed statements on a pinned session. Supply the complete
// history and a dedicated migration pool with default autocommit. The caller
// owns the pool. PostgreSQL and SQLite commit the pending batch atomically.
// MySQL records a dirty entry before each DDL statement. Inspect and reconcile
// an interrupted MySQL step explicitly before running Apply again.
func Apply(ctx context.Context, pool *sql.DB, engine sqlstore.Engine, steps []Step) (result error) {
	if pool == nil || ctx == nil {
		return errors.New("migrate: database and context required")
	}
	if engine != sqlstore.SQLite && engine != sqlstore.PostgreSQL && engine != sqlstore.MySQL {
		return errors.New("migrate: unsupported engine")
	}
	steps, err := Plan(steps, nil)
	if err != nil {
		return err
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err := conn.Close(); err != nil && !errors.Is(err, sql.ErrConnDone) {
			result = errors.Join(result, err)
		}
	}()
	if engine == sqlstore.MySQL {
		return applyMySQL(ctx, conn, steps)
	}
	// An explicit transaction permits SQLite to reserve its writer before
	// reading the ledger. Never return a session in an unknown transaction.
	begin := "BEGIN"
	if engine == sqlstore.SQLite {
		begin = "BEGIN IMMEDIATE"
	}
	if _, err := conn.ExecContext(ctx, begin); err != nil {
		discard(conn)
		return err
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(cleanup, "ROLLBACK"); err != nil {
			discard(conn)
			result = errors.Join(result, err)
		}
	}()
	if engine == sqlstore.PostgreSQL {
		var locked bool
		if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock(1735860234, 1)").Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return sqlstore.ErrBusy
		}
	}
	if err := applyPending(ctx, conn, engine, steps); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, "COMMIT")
	committed = err == nil
	return err
}

func discard(conn *sql.Conn) {
	// Returning ErrBadConn from Raw asks database/sql to destroy this session.
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func applyMySQL(ctx context.Context, conn *sql.Conn, steps []Step) (result error) {
	var locked int
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK('wire_schema_migrations',0)").Scan(&locked); err != nil {
		discard(conn)
		return err
	}
	if locked != 1 {
		return sqlstore.ErrBusy
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released int
		err := conn.QueryRowContext(cleanup, "SELECT RELEASE_LOCK('wire_schema_migrations')").Scan(&released)
		if err != nil || released != 1 {
			discard(conn)
			result = errors.Join(result, errors.New("migrate: could not release migration lock"), err)
		}
	}()
	var auto int
	if err := conn.QueryRowContext(ctx, "SELECT @@autocommit").Scan(&auto); err != nil {
		return err
	}
	if auto != 1 {
		return errors.New("migrate: MySQL requires autocommit")
	}
	return applyPending(ctx, conn, sqlstore.MySQL, steps)
}

func applyPending(ctx context.Context, conn *sql.Conn, engine sqlstore.Engine, steps []Step) error {
	ddl := ledger
	if engine == sqlstore.MySQL {
		ddl += " ENGINE=InnoDB"
	}
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		return err
	}
	history, err := readLedger(ctx, conn)
	if err != nil {
		return err
	}
	pending, err := Plan(steps, history)
	if err != nil {
		return err
	}
	insert := "INSERT INTO wire_schema_migrations (version,name,checksum,dirty) VALUES (?,?,?,?)"
	if engine == sqlstore.PostgreSQL {
		insert = "INSERT INTO wire_schema_migrations (version,name,checksum,dirty) VALUES ($1,$2,$3,$4)"
	}
	for _, step := range pending {
		dirty := engine == sqlstore.MySQL
		if _, err := conn.ExecContext(ctx, insert, step.Version, step.Name, step.Checksum(), dirty); err != nil {
			return fmt.Errorf("record migration %d: %w", step.Version, err)
		}
		if _, err := conn.ExecContext(ctx, step.SQL); err != nil {
			return fmt.Errorf("apply migration %d: %w", step.Version, err)
		}
		if dirty {
			res, err := conn.ExecContext(ctx, "UPDATE wire_schema_migrations SET dirty=FALSE WHERE version=? AND checksum=? AND dirty=TRUE", step.Version, step.Checksum())
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n != 1 {
				return errors.New("migrate: dirty ledger entry changed")
			}
		}
	}
	return nil
}

func readLedger(ctx context.Context, conn *sql.Conn) ([]Entry, error) {
	rows, err := conn.QueryContext(ctx, "SELECT version,name,checksum,dirty FROM wire_schema_migrations ORDER BY version")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []Entry
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.Version, &e.Name, &e.Checksum, &e.Dirty); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}
