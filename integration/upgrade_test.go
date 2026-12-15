package integration

import (
	"testing"
	"time"

	"github.com/luminyra/tide"
	"github.com/luminyra/tide/tidetest"
)

// v01Table is the process table as tide v0.1 created it, without labels.
func v01Table(postgres bool) string {
	bigint, json, ts := "BIGINT", "JSONB", "TIMESTAMPTZ"
	if !postgres {
		bigint, json, ts = "INTEGER", "TEXT", "INTEGER"
	}
	return `CREATE TABLE tide_process (
	id TEXT PRIMARY KEY, kind TEXT NOT NULL, idempotency_key TEXT NOT NULL,
	subject TEXT NOT NULL DEFAULT '', state TEXT NOT NULL, event TEXT NOT NULL DEFAULT '',
	version ` + bigint + ` NOT NULL, data ` + json + ` NOT NULL, deadline ` + ts + `,
	lease_owner TEXT NOT NULL DEFAULT '', lease_generation ` + bigint + ` NOT NULL DEFAULT 0,
	lease_expires ` + ts + `, attempts ` + bigint + ` NOT NULL DEFAULT 0, progress ` + json + `,
	external_id TEXT NOT NULL DEFAULT '', checkpoint TEXT NOT NULL DEFAULT '', result ` + json + `,
	reason TEXT NOT NULL DEFAULT '', created_at ` + ts + ` NOT NULL, updated_at ` + ts + ` NOT NULL,
	ended_at ` + ts + `, UNIQUE (kind, idempotency_key)
)`
}

// testUpgrade upgrades a v0.1 table with a process in it, as the README
// says, and claims the process with a filter.
func testUpgrade(t *testing.T, d database) {
	ctx := t.Context()
	f := d.fixture(t, true)
	if _, err := f.pool.ExecContext(ctx, "DROP TABLE tide_process"); err != nil {
		t.Fatal(err)
	}
	created := any("2026-12-15T09:00:00Z")
	if !d.postgres {
		created = time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC).UnixMicro()
	}
	for _, stmt := range []string{v01Table(d.postgres)} {
		if _, err := f.pool.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.pool.ExecContext(ctx, rebind(d.postgres, "INSERT INTO tide_process (id, kind, idempotency_key, state, version, data, created_at, updated_at) "+
		"VALUES ('old', 'command', 'old', 'queued', 1, '{}', ?, ?)"), created, created); err != nil {
		t.Fatal(err)
	}
	stmts := f.store.Schema()
	if !d.postgres {
		stmts = append(f.store.Upgrade(), stmts...)
	}
	for range 2 {
		for _, stmt := range stmts {
			if _, err := f.pool.ExecContext(ctx, stmt); err != nil {
				t.Fatal(stmt, err)
			}
		}
		if !d.postgres {
			stmts = f.store.Schema() // the upgrade runs once on SQLite
		}
	}
	engine, err := tide.New(f.store, tide.Config{})
	if err != nil {
		t.Fatal(err)
	}
	commands := tide.MustRegister(engine, tidetest.CommandSpec())
	p, err := commands.ClaimNextWith(ctx, tide.Claim[tidetest.Command]{
		Event: "deliver", Owner: "w1", TTL: time.Minute,
		Filter: tide.Filter[tidetest.Command]{Within: []string{}},
	})
	if err != nil || p.ID != "old" || p.Labels != nil {
		t.Fatalf("claimed %+v, %v", p, err)
	}
}

func TestSQLiteUpgrade(t *testing.T) { testUpgrade(t, sqlite()) }
