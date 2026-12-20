// Package fwmigrate adapts reviewed migration data for an installed fw command.
package fwmigrate

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/migrate"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/mysql"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/postgres"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/sqlite"
)

const maxDataSize = 1 << 20

var (
	errInvalidData = errors.New("fwmigrate: invalid migration data")
	errInvalidDSN  = errors.New("fwmigrate: data source name is required")
	errApply       = errors.New("fwmigrate: migration failed")
)

type document struct {
	Engine string       `json:"engine"`
	Steps  []stepObject `json:"steps"`
}

type stepObject struct {
	Version int    `json:"version"`
	Name    string `json:"name"`
	SQL     string `json:"sql"`
}

// Item describes a migration without exposing its SQL statement.
type Item struct {
	Version  int    `json:"version"`
	Name     string `json:"name"`
	Checksum string `json:"checksum"`
}

// Plan strictly validates migration JSON without connecting to a database.
// The returned plan starts from an empty applied ledger.
func Plan(data []byte) ([]Item, error) {
	_, steps, err := parse(data)
	if err != nil {
		return nil, err
	}
	items := make([]Item, len(steps))
	for i, step := range steps {
		items[i] = Item{Version: step.Version, Name: step.Name, Checksum: step.Checksum()}
	}
	return items, nil
}

// Apply validates migration JSON, opens a dedicated provider pool and applies
// the complete history. The caller supplies explicit database credentials.
func Apply(ctx context.Context, data []byte, dsn string) (result error) {
	if ctx == nil {
		return errors.New("fwmigrate: context is required")
	}
	doc, steps, err := parse(data)
	if err != nil {
		return err
	}
	if strings.TrimSpace(dsn) == "" {
		return errInvalidDSN
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	pool, engine, err := open(ctx, doc.Engine, dsn)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errApply
	}
	defer func() {
		if err := pool.Close(); err != nil && result == nil {
			result = errApply
		}
	}()
	if err := migrate.Apply(ctx, pool, engine, steps); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errApply
	}
	return nil
}

func parse(data []byte) (document, []migrate.Step, error) {
	if len(data) == 0 || len(data) > maxDataSize {
		return document{}, nil, errInvalidData
	}
	var doc document
	if err := json.Unmarshal(data, &doc, json.RejectUnknownMembers(true)); err != nil {
		return document{}, nil, errInvalidData
	}
	if doc.Engine != "sqlite" && doc.Engine != "postgres" && doc.Engine != "mysql" {
		return document{}, nil, errInvalidData
	}
	if len(doc.Steps) == 0 {
		return document{}, nil, errInvalidData
	}
	steps := make([]migrate.Step, len(doc.Steps))
	for i, step := range doc.Steps {
		steps[i] = migrate.Step{Version: step.Version, Name: step.Name, SQL: step.SQL}
	}
	if _, err := migrate.Plan(steps, nil); err != nil {
		return document{}, nil, errInvalidData
	}
	return doc, steps, nil
}

func open(ctx context.Context, name, dsn string) (*sql.DB, sqlstore.Engine, error) {
	var (
		pool   *sql.DB
		engine sqlstore.Engine
		err    error
	)
	switch name {
	case "sqlite":
		pool, err = sqlite.Open(ctx, dsn, 5*time.Second)
		engine = sqlstore.SQLite
	case "postgres":
		pool, err = postgres.Open(ctx, dsn)
		engine = sqlstore.PostgreSQL
	case "mysql":
		pool, err = mysql.Open(ctx, dsn)
		engine = sqlstore.MySQL
	default:
		return nil, sqlstore.Engine(""), errInvalidData
	}
	if err != nil {
		return nil, sqlstore.Engine(""), err
	}
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(1)
	return pool, engine, nil
}
