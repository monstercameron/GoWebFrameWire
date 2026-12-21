package fwmigrate

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func FuzzParseMigrationDocument(f *testing.F) {
	f.Add([]byte(validData))
	f.Add([]byte(`{"engine":"sqlite","steps":[]}`))
	f.Add([]byte{0xff, '{', '}'})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > maxDataSize+1 {
			t.Skip()
		}
		_, _, _ = parse(raw)
	})
}

const validData = `{"engine":"sqlite","steps":[{"version":1,"name":"init","sql":"CREATE TABLE records (id INTEGER PRIMARY KEY)"}]}`

func TestPlan(t *testing.T) {
	items, err := Plan([]byte(validData))
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d plan items, want 1", len(items))
	}
	if items[0].Version != 1 || items[0].Name != "init" || items[0].Checksum == "" {
		t.Fatalf("got item %+v, want version, name and checksum", items[0])
	}
	encoded, err := json.Marshal(items[0])
	if err != nil {
		t.Fatal(err)
	}
	got := string(encoded)
	if strings.Contains(got, "CREATE TABLE") || !strings.Contains(got, `"version"`) || !strings.Contains(got, `"name"`) || !strings.Contains(got, `"checksum"`) {
		t.Fatalf("got plan JSON %s, want lowercase metadata fields without SQL", got)
	}
}

func TestPlanRejectsInvalidInput(t *testing.T) {
	tooLarge := []byte(`{"engine":"sqlite","steps":[]}`)
	tooLarge = append(tooLarge, make([]byte, maxDataSize)...)
	tests := []struct {
		name string
		data []byte
	}{
		{name: "empty", data: nil},
		{name: "oversized", data: tooLarge},
		{name: "top-level null", data: []byte(`null`)},
		{name: "array root", data: []byte(`[]`)},
		{name: "unknown field", data: []byte(strings.Replace(validData, `"steps"`, `"dsn":"secret","steps"`, 1))},
		{name: "hidden dsn in step", data: []byte(strings.Replace(validData, `"sql"`, `"dsn":"secret","sql"`, 1))},
		{name: "duplicate field", data: []byte(strings.Replace(validData, `"engine":"sqlite"`, `"engine":"sqlite","engine":"mysql"`, 1))},
		{name: "unknown nested field", data: []byte(strings.Replace(validData, `"version":1`, `"version":1,"extra":true`, 1))},
		{name: "trailing JSON", data: []byte(validData + ` {}`)},
		{name: "invalid engine", data: []byte(strings.Replace(validData, `"sqlite"`, `"oracle"`, 1))},
		{name: "empty steps", data: []byte(`{"engine":"sqlite","steps":[]}`)},
		{name: "wrong version type", data: []byte(strings.Replace(validData, `"version":1`, `"version":"1"`, 1))},
		{name: "invalid sequence", data: []byte(strings.Replace(validData, `"version":1`, `"version":2`, 1))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Plan(tt.data); !errors.Is(err, errInvalidData) {
				t.Fatalf("got error %v, want %v", err, errInvalidData)
			}
		})
	}
}

func TestApplySQLiteReplayAndChecksumProtection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration.db")
	ctx := context.Background()
	if err := Apply(ctx, []byte(validData), path); err != nil {
		t.Fatal(err)
	}
	if err := Apply(ctx, []byte(validData), path); err != nil {
		t.Fatalf("replay: %v", err)
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close verification database: %v", err)
		}
	})
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM wire_schema_migrations WHERE version=1 AND name='init' AND dirty=FALSE`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("got %d applied ledger entries, want 1", count)
	}

	changed := strings.Replace(validData, "id INTEGER PRIMARY KEY", "id INTEGER, title TEXT", 1)
	err = Apply(ctx, []byte(changed), path)
	if !errors.Is(err, errApply) {
		t.Fatalf("got error %v for changed SQL, want safe apply error", err)
	}
	if strings.Contains(err.Error(), "CREATE TABLE") || strings.Contains(err.Error(), path) {
		t.Fatalf("got error containing SQL or path: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('records') WHERE name='title'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("got title column count %d after checksum mismatch, want 0", count)
	}
}

func TestApplyValidatesBeforeOpeningDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "must-not-exist.db")
	data := []byte(strings.Replace(validData, `"sql"`, `"dsn":"hidden","sql"`, 1))
	err := Apply(context.Background(), data, path)
	if !errors.Is(err, errInvalidData) {
		t.Fatalf("got error %v, want %v", err, errInvalidData)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("got database stat error %v, want os.ErrNotExist", err)
	}
}

func TestApplyContextAndRequiredDSN(t *testing.T) {
	if err := Apply(context.Background(), []byte(validData), " "); !errors.Is(err, errInvalidDSN) {
		t.Fatalf("got error %v, want %v", err, errInvalidDSN)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Apply(ctx, []byte(validData), filepath.Join(t.TempDir(), "cancelled.db")); !errors.Is(err, context.Canceled) {
		t.Fatalf("got error %v, want context.Canceled", err)
	}
}
