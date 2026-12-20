// Package postgres adapts PostgreSQL errors and connections to database/sql.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
)

// Open creates and verifies a PostgreSQL pool using pgx's database/sql driver.
// The caller owns the returned pool and must close it. Errors never include dsn.
func Open(ctx context.Context, dsn string) (*sql.DB, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres: data source name is required")
	}

	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("postgres: invalid connection configuration")
	}
	db := stdlib.OpenDB(*config)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		if errors.Is(err, context.Canceled) {
			return nil, context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		return nil, errors.New("postgres: connection check failed")
	}
	return db, nil
}

// Classify maps PostgreSQL uniqueness and transient transaction conflicts to
// the shared SQL store categories while retaining the original driver error.
func Classify(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return err
	}

	switch pgErr.Code {
	case "23505":
		return errors.Join(sqlstore.ErrDuplicate, err)
	case "40001", "40P01", "55P03":
		return errors.Join(sqlstore.ErrBusy, err)
	default:
		return err
	}
}
