// Package sqlstore defines shared failure categories for Wire SQL providers.
// Retain ownership of pools and transactions in the application.
package sqlstore

import "errors"

// Engine selects SQL syntax for a reviewed set of statements.
type Engine string

const (
	// PostgreSQL uses numbered parameters and transactional DDL.
	PostgreSQL Engine = "postgres"
	// SQLite uses a local file and a single writer.
	SQLite Engine = "sqlite"
	// MySQL uses InnoDB and implicitly commits many DDL statements.
	MySQL Engine = "mysql"
)

var (
	// ErrBusy indicates transient contention. Never replay an uncertain commit.
	ErrBusy = errors.New("sqlstore: database busy")
	// ErrDuplicate indicates a primary key or unique constraint conflict.
	ErrDuplicate = errors.New("sqlstore: duplicate key")
)
