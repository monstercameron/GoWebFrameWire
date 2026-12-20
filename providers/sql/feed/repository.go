// Package feed demonstrates application-owned SQL over Wire's shared reader.
// The caller authorizes tenant-wide feed access and owns the database pool.
package feed

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWerks/db"
	sqlstore "github.com/monstercameron/GoWebFrameWire/providers/sql"
	"github.com/monstercameron/GoWebFrameWire/store"
)

// Post is the reference application's shared value. Rank may tie across posts.
type Post struct {
	ID   string
	Rank int64
	Body string
}

// Repository uses a caller-owned pool. Its methods are safe for concurrent use.
type Repository struct {
	*store.Reader[Post]
	pool                    *sql.DB
	engine                  sqlstore.Engine
	classify                func(error) error
	insert, update, current string
}

// Schema returns the reviewed initial DDL. Apply it explicitly before serving.
// A tenant and a post ID use exact comparisons, including on MySQL.
func Schema(engine sqlstore.Engine) (string, error) {
	key, body, suffix := "TEXT", "TEXT", ""
	switch engine {
	case sqlstore.PostgreSQL:
		key = `TEXT COLLATE "C"`
	case sqlstore.SQLite:
	case sqlstore.MySQL:
		key, body, suffix = "VARBINARY(128)", "BLOB", " ENGINE=InnoDB"
	default:
		return "", store.ErrInvalidArgument
	}
	return "CREATE TABLE wire_feed (tenant " + key + " NOT NULL, post_id " + key +
		" NOT NULL, sort_key BIGINT NOT NULL, body " + body + " NOT NULL, revision BIGINT NOT NULL, PRIMARY KEY (tenant, post_id))" + suffix, nil
}

type position struct {
	Rank int64
	ID   string
}

// New binds the reference queries and driver classifier. It never changes the schema.
func New(pool *sql.DB, engine sqlstore.Engine, classify func(error) error, signingKey []byte) (*Repository, error) {
	if pool == nil || classify == nil {
		return nil, store.ErrInvalidArgument
	}
	if _, err := Schema(engine); err != nil {
		return nil, err
	}
	const columns = "SELECT post_id,sort_key,body,revision FROM wire_feed WHERE tenant="
	const order = " ORDER BY sort_key,post_id LIMIT "
	read := columns + "? AND post_id=?"
	first := columns + "?" + order + "?"
	next := columns + "? AND (sort_key,post_id) > (?,?)" + order + "?"
	const create = "INSERT INTO wire_feed (tenant,post_id,sort_key,body,revision) VALUES "
	const update = "UPDATE wire_feed SET body="
	const current = "SELECT revision,body FROM wire_feed WHERE tenant="
	r := &Repository{pool: pool, engine: engine, classify: classify,
		insert:  create + "(?,?,?,?,1)",
		update:  update + "?,revision=revision+1 WHERE tenant=? AND post_id=? AND revision=? AND body<>?",
		current: current + "? AND post_id=?",
	}
	if engine == sqlstore.PostgreSQL {
		read = columns + "$1 AND post_id=$2"
		first = columns + "$1" + order + "$2"
		next = columns + "$1 AND (sort_key,post_id) > ($2,$3)" + order + "$4"
		r.insert = create + "($1,$2,$3,$4,1)"
		r.update = update + "$1,revision=revision+1 WHERE tenant=$2 AND post_id=$3 AND revision=$4 AND body<>$1 RETURNING revision"
		r.current = current + "$1 AND post_id=$2"
	}
	if engine != sqlstore.SQLite {
		r.current += " FOR UPDATE"
	}
	reader, err := store.New(pool, store.ReaderConfig[Post]{
		QueryID: "feed.v1", Order: "sort_key,post_id", ReadSQL: read, ListSQL: first, ListAfterSQL: next,
		MaxPage: 100, CursorTTL: 10 * time.Minute, SigningKey: signingKey,
		Scan: func(row db.Scanner) (store.Record[Post], error) {
			var item store.Record[Post]
			err := row.Scan(&item.Value.ID, &item.Value.Rank, &item.Value.Body, &item.Revision)
			return item, err
		},
		Position: func(p Post) ([]byte, error) { return json.Marshal(position{Rank: p.Rank, ID: p.ID}) },
		AfterArgs: func(raw []byte) ([]any, error) {
			var pos position
			if err := json.Unmarshal(raw, &pos); err != nil {
				return nil, err
			}
			return []any{pos.Rank, pos.ID}, nil
		},
	})
	if err != nil {
		return nil, err
	}
	r.Reader = reader
	return r, nil
}

func validKey(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 128 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func validWrite(scope store.Scope, id, body string) bool {
	return validKey(scope.Tenant) && validKey(id) && strings.TrimSpace(scope.Principal) != "" &&
		utf8.ValidString(scope.Principal) && utf8.ValidString(body) && len(body) <= 65535 && !strings.ContainsRune(body, 0)
}

// Create inserts a new post at revision one. A duplicate never overwrites it.
func (r *Repository) Create(ctx context.Context, scope store.Scope, post Post) error {
	if !validWrite(scope, post.ID, post.Body) {
		return store.ErrInvalidArgument
	}
	_, err := r.pool.ExecContext(ctx, r.insert, scope.Tenant, post.ID, post.Rank, post.Body)
	return r.classify(err)
}

// Edit changes the body only if the revision matches. An unchanged body keeps
// its revision. An uncertain commit returns an error without retrying.
func (r *Repository) Edit(ctx context.Context, scope store.Scope, id, body string, expected store.Revision) (store.Revision, error) {
	if !validWrite(scope, id, body) || expected == 0 || expected >= math.MaxInt64 {
		return 0, store.ErrInvalidArgument
	}
	var revision store.Revision
	err := db.InTx(ctx, r.pool, nil, func(ctx context.Context, tx *sql.Tx) error {
		if r.engine == sqlstore.PostgreSQL {
			err := tx.QueryRowContext(ctx, r.update, body, scope.Tenant, id, expected).Scan(&revision)
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		} else {
			result, err := tx.ExecContext(ctx, r.update, body, scope.Tenant, id, expected, body)
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if n == 1 {
				revision = expected + 1
				return nil
			}
		}
		// Excluding unchanged bodies from UPDATE avoids relying on the driver's
		// matched-versus-modified row count. Check absence and staleness here.
		var actual string
		err := tx.QueryRowContext(ctx, r.current, scope.Tenant, id).Scan(&revision, &actual)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if actual != body {
			// A concurrent insert can become visible between UPDATE and SELECT.
			return store.ErrStaleRevision
		}
		return store.CheckRevision(expected, revision)
	})
	if err != nil {
		return 0, r.classify(err)
	}
	return revision, nil
}
