// Package sqlite opens durable SQLite files and classifies provider errors.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// Open returns a pool connected only to the named SQLite file. It rejects URI
// and in-memory paths so a configuration mistake cannot silently lose data.
// Busy timeout and foreign-key enforcement are applied to every new connection.
func Open(ctx context.Context, path string, busyTimeout time.Duration) (*sql.DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == "" || (len(path) >= len("file:") && strings.EqualFold(path[:len("file:")], "file:")) || path == ":memory:" || strings.IndexByte(path, 0) >= 0 {
		return nil, errors.New("sqlite: path must name a file, not a URI or memory database")
	}
	if busyTimeout < 0 || busyTimeout%time.Millisecond != 0 || busyTimeout/time.Millisecond > time.Duration(1<<31-1) {
		return nil, errors.New("sqlite: busy timeout must be a whole number of milliseconds within SQLite's supported range")
	}

	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: resolve database path: %w", err)
	}
	uriPath := filepath.ToSlash(absPath)
	if len(uriPath) >= 2 && uriPath[1] == ':' {
		// SQLite URI parsing treats a drive letter as an authority unless the
		// drive path has the leading slash required by file:///C:/... syntax.
		uriPath = "/" + uriPath
	}
	u := url.URL{Scheme: "file", Path: uriPath}
	query := url.Values{}
	query.Add("_pragma", "busy_timeout="+fmt.Sprint(busyTimeout.Milliseconds()))
	query.Add("_pragma", "foreign_keys=on")
	u.RawQuery = query.Encode()

	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, fmt.Errorf("sqlite: open database: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			return nil, errors.Join(fmt.Errorf("sqlite: connect to database: %w", err), closeErr)
		}
		return nil, fmt.Errorf("sqlite: connect to database: %w", err)
	}
	return db, nil
}

// Classify wraps SQLite busy, locked, unique and primary-key errors with the
// shared SQL provider categories. Other errors are returned unchanged.
func Classify(err error) error {
	if err == nil {
		return nil
	}
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return err
	}

	code := sqliteErr.Code()
	switch code & 0xff {
	case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED:
		return fmt.Errorf("%w: %w", sqlstore.ErrBusy, err)
	case sqlite3.SQLITE_CONSTRAINT:
		if code == sqlite3.SQLITE_CONSTRAINT_UNIQUE || code == sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY {
			return fmt.Errorf("%w: %w", sqlstore.ErrDuplicate, err)
		}
	}
	return err
}
