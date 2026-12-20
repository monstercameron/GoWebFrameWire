// Package mysql adapts MySQL connections and errors to Wire's SQL contract.
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/go-sql-driver/mysql"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
)

// Open validates a MySQL data source name and confirms that the database is
// reachable. The caller owns the returned pool and must close it.
func Open(ctx context.Context, dsn string) (*sql.DB, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("mysql: data source name is required")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, errors.New("mysql: invalid connection configuration")
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close() // Close cannot fail for a newly opened pool.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("mysql: connection check failed")
	}
	return db, nil
}

// Classify maps MySQL uniqueness and transient transaction conflicts to Wire's
// shared SQL error categories. Other errors, including cancellation, are
// returned unchanged.
func Classify(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return err
	}

	switch mysqlErr.Number {
	case 1062:
		return errors.Join(sqlstore.ErrDuplicate, err)
	case 1205, 1213:
		return errors.Join(sqlstore.ErrBusy, err)
	default:
		return err
	}
}
