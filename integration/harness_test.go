package integration

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
	"github.com/luminyra/tide/tidetest"
)

// stagingOutbox stages messages in a plain table of the same transaction,
// as dove/outbox does, so tests can read what committed.
type stagingOutbox struct {
	postgres bool
	wakes    atomic.Int32
}

type publishFunc func(ctx context.Context, msgs ...dove.Message) error

func (f publishFunc) Publish(ctx context.Context, msgs ...dove.Message) error { return f(ctx, msgs...) }

func (o *stagingOutbox) Publisher(tx *sql.Tx) dove.Publisher {
	query := "INSERT INTO staged (topic, msg_key) VALUES (?, ?)"
	if o.postgres {
		query = "INSERT INTO staged (topic, msg_key) VALUES ($1, $2)"
	}
	return publishFunc(func(ctx context.Context, msgs ...dove.Message) error {
		for _, m := range msgs {
			if _, err := tx.ExecContext(ctx, query, m.Topic, m.Key); err != nil {
				return err
			}
		}
		return nil
	})
}

func (o *stagingOutbox) Wake() { o.wakes.Add(1) }

// database opens one database for a test.
type database struct {
	open     func(t *testing.T) *sql.DB
	dialect  cask.Dialect
	postgres bool
}

// fixture is a store on a fresh schema with its pools.
type fixture struct {
	pool   *sql.DB
	db     *cask.DB
	store  *tide.SQLStore
	outbox *stagingOutbox
}

func (d database) fixture(t *testing.T, fresh bool) *fixture {
	t.Helper()
	pool := d.open(t)
	db, err := cask.New(pool, cask.Config{Dialect: d.dialect})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{pool: pool, db: db, outbox: &stagingOutbox{postgres: d.postgres}}
	f.store, err = tide.NewSQLStore(db, tide.SQLConfig{Outbox: f.outbox})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if fresh {
		for _, stmt := range []string{"DROP TABLE IF EXISTS tide_process", "DROP TABLE IF EXISTS staged"} {
			if _, err := pool.ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
	}
	seq := "seq INTEGER PRIMARY KEY AUTOINCREMENT"
	if d.postgres {
		seq = "seq BIGSERIAL PRIMARY KEY"
	}
	stmts := append(f.store.Schema(), "CREATE TABLE IF NOT EXISTS staged ("+seq+", topic TEXT NOT NULL, msg_key TEXT NOT NULL)")
	for range 2 { // the schema can be applied again
		for _, stmt := range stmts {
			if _, err := pool.ExecContext(ctx, stmt); err != nil {
				t.Fatal(stmt, err)
			}
		}
	}
	return f
}

func (f *fixture) staged(t *testing.T) []dove.Message {
	t.Helper()
	rows, err := f.pool.QueryContext(t.Context(), "SELECT topic, msg_key FROM staged ORDER BY seq")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []dove.Message
	for rows.Next() {
		var m dove.Message
		if err := rows.Scan(&m.Topic, &m.Key); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func (f *fixture) count(t *testing.T, query string) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRowContext(t.Context(), query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// harness runs tidetest on d, one fresh schema per test.
func (d database) harness() tidetest.Harness {
	var mu sync.Mutex
	fixtures := map[tide.Store]*fixture{}
	keep := func(f *fixture) tide.Store {
		mu.Lock()
		defer mu.Unlock()
		fixtures[f.store] = f
		return f.store
	}
	get := func(s tide.Store) *fixture {
		mu.Lock()
		defer mu.Unlock()
		return fixtures[s]
	}
	return tidetest.Harness{
		Store:  func(t *testing.T) tide.Store { return keep(d.fixture(t, true)) },
		Reopen: func(t *testing.T, _ tide.Store) tide.Store { return keep(d.fixture(t, false)) },
		Staged: func(t *testing.T, s tide.Store) []dove.Message { return get(s).staged(t) },
	}
}

func rebind(postgres bool, query string) string {
	if !postgres {
		return query
	}
	n := 0
	var b strings.Builder
	for _, c := range query {
		if c == '?' {
			n++
			b.WriteString("$" + strconv.Itoa(n))
			continue
		}
		b.WriteRune(c)
	}
	return b.String()
}
