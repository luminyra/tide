package integration

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
	"github.com/luminyra/tide/tidetest"
	_ "modernc.org/sqlite"
)

func sqlite() database {
	var mu sync.Mutex
	paths := map[*testing.T]string{}
	return database{
		dialect: cask.SQLite,
		open: func(t *testing.T) *sql.DB {
			mu.Lock()
			path, ok := paths[t]
			if !ok {
				path = filepath.Join(t.TempDir(), "tide.sqlite")
				paths[t] = path
			}
			mu.Unlock()
			pool, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_time_format=sqlite")
			if err != nil {
				t.Fatal(err)
			}
			pool.SetMaxOpenConns(1)
			t.Cleanup(func() { _ = pool.Close() })
			return pool
		},
	}
}

func TestSQLiteStore(t *testing.T) {
	tidetest.Run(t, sqlite().harness())
}

func TestSQLiteTransactions(t *testing.T) {
	testTransactions(t, sqlite())
}

func TestSQLiteInvalid(t *testing.T) {
	ctx := t.Context()
	if _, err := tide.NewSQLStore(nil, tide.SQLConfig{}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("nil DB: %v", err)
	}
	f := sqlite().fixture(t, true)
	for _, table := range []string{"a.b.c", "bad-name", "1abc", "a.", ""} {
		if table == "" {
			continue
		}
		if _, err := tide.NewSQLStore(f.db, tide.SQLConfig{Table: table}); !errors.Is(err, tide.ErrInvalid) {
			t.Fatalf("table %q: %v", table, err)
		}
	}
	mysql, err := cask.New(f.pool, cask.Config{Dialect: cask.MySQL(func(error) cask.Class { return cask.Other })})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tide.NewSQLStore(mysql, tide.SQLConfig{}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("mysql: %v", err)
	}
	// A custom table name, without an outbox.
	custom, err := tide.NewSQLStore(f.db, tide.SQLConfig{Table: "jobs_2"})
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range custom.Schema() {
		if _, err := f.pool.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	engine, err := tide.New(custom, tide.Config{})
	if err != nil {
		t.Fatal(err)
	}
	jobs := tide.MustRegister(engine, tidetest.JobSpec())
	if _, err := jobs.Start(ctx, tide.Start[tidetest.Job]{Messages: []dove.Message{{Topic: "x"}}}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("messages without an outbox: %v", err)
	}
	p, err := jobs.Start(ctx, tide.Start[tidetest.Job]{Data: tidetest.Job{Command: "c"}})
	if err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, "SELECT count(*) FROM jobs_2"); n != 1 {
		t.Fatalf("custom table holds %d", n)
	}
	// Data that no longer decodes into T, and a corrupt time.
	if _, err := f.pool.ExecContext(ctx, `UPDATE jobs_2 SET data = '"text"'`); err != nil {
		t.Fatal(err)
	}
	if _, err := jobs.Get(ctx, p.ID); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("undecodable data: %v", err)
	}
	if _, err := jobs.List(ctx, tide.Query{}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("undecodable data in a list: %v", err)
	}
	if _, err := f.pool.ExecContext(ctx, `UPDATE jobs_2 SET data = '{}', created_at = 'yesterday'`); err != nil {
		t.Fatal(err)
	}
	if _, err := jobs.Get(ctx, p.ID); err == nil || errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("corrupt time: %v", err)
	}
	if _, err := jobs.List(ctx, tide.Query{}); err == nil {
		t.Fatal("corrupt time in a list")
	}
	// Statements fail once the pool is closed.
	_ = f.pool.Close()
	if _, err := jobs.List(ctx, tide.Query{}); err == nil {
		t.Fatal("list on a closed pool")
	}
	if _, err := engine.Sweep(ctx); err == nil {
		t.Fatal("sweep on a closed pool")
	}
	if _, err := jobs.Start(ctx, tide.Start[tidetest.Job]{}); err == nil {
		t.Fatal("start on a closed pool")
	}
}

// testTransactions checks that calls join the application's transaction.
func testTransactions(t *testing.T, d database) {
	ctx := t.Context()
	f := d.fixture(t, true)
	if _, err := f.pool.ExecContext(ctx, "DROP TABLE IF EXISTS orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.ExecContext(ctx, "CREATE TABLE orders (id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	var observed atomic.Int32
	clock := tidetest.NewClock()
	engine, err := tide.New(f.store, tide.Config{Now: clock.Now, Observe: func(context.Context, tide.Transition) { observed.Add(1) }})
	if err != nil {
		t.Fatal(err)
	}
	approvals := tide.MustRegister(engine, tidetest.ApprovalSpec())
	insert := rebind(d.postgres, "INSERT INTO orders (id) VALUES (?)")
	abort := errors.New("abort")

	// A cask transaction that rolls back takes the process with it.
	err = f.db.Tx(ctx, func(ctx context.Context) error {
		if _, err := approvals.Start(ctx, tide.Start[tidetest.Approval]{Key: "cask-1", Messages: []dove.Message{{Topic: "created"}}}); err != nil {
			return err
		}
		if _, err := f.db.Exec(ctx, "INSERT INTO orders (id) VALUES (@id)", cask.Args{"id": "order-1"}); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	if _, err := approvals.ByKey(ctx, "cask-1"); !errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("rolled-back process: %v", err)
	}
	if len(f.staged(t)) != 0 || f.count(t, "SELECT count(*) FROM orders") != 0 || observed.Load() != 0 || f.outbox.wakes.Load() != 0 {
		t.Fatal("a rolled-back transaction left traces")
	}
	// A committed one writes everything, and observes after the commit.
	err = f.db.Tx(ctx, func(ctx context.Context) error {
		p, err := approvals.Start(ctx, tide.Start[tidetest.Approval]{Key: "cask-2"})
		if err != nil {
			return err
		}
		if _, err := approvals.Fire(ctx, p.ID, "approve", tide.Change[tidetest.Approval]{Messages: []dove.Message{{Topic: "dispatch"}}}); err != nil {
			return err
		}
		// Reads in the transaction see its writes.
		if got, err := approvals.Get(ctx, p.ID); err != nil || got.State != "approved" {
			t.Errorf("read in the transaction: %+v, %v", got, err)
		}
		if observed.Load() != 0 {
			t.Error("observed before the commit")
		}
		_, err = f.db.Exec(ctx, "INSERT INTO orders (id) VALUES (@id)", cask.Args{"id": "order-2"})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if observed.Load() != 2 || len(f.staged(t)) != 1 || f.outbox.wakes.Load() != 1 {
		t.Fatalf("observed %d, staged %d, wakes %d", observed.Load(), len(f.staged(t)), f.outbox.wakes.Load())
	}

	// A plain *sql.Tx, through WithTx.
	tx, err := f.pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	txctx := tide.WithTx(ctx, tx)
	if _, err := approvals.Start(txctx, tide.Start[tidetest.Approval]{Key: "raw-1", Messages: []dove.Message{{Topic: "raw"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, insert, "order-3"); err != nil {
		t.Fatal(err)
	}
	if _, err := approvals.ByKey(txctx, "raw-1"); err != nil {
		t.Fatalf("read in the raw transaction: %v", err)
	}
	if page, err := approvals.List(txctx, tide.Query{}); err != nil || len(page.Items) != 2 {
		t.Fatalf("list in the raw transaction: %d, %v", len(page.Items), err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := approvals.ByKey(ctx, "raw-1"); !errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("rolled-back raw process: %v", err)
	}
	tx, err = f.pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	txctx = tide.WithTx(ctx, tx)
	if _, err := approvals.Start(txctx, tide.Start[tidetest.Approval]{Key: "raw-2", Messages: []dove.Message{{Topic: "raw"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := approvals.Fire(txctx, "missing", "approve", tide.Change[tidetest.Approval]{}); !errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("missing in the raw transaction: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := approvals.ByKey(ctx, "raw-2"); err != nil {
		t.Fatal(err)
	}
	if n := len(f.staged(t)); n != 2 {
		t.Fatalf("staged %d", n)
	}
	// The deadline is stored and swept as in any other transaction.
	later, err := tide.New(f.store, tide.Config{Now: func() time.Time { return clock.Now().Add(48 * time.Hour) }})
	if err != nil {
		t.Fatal(err)
	}
	tide.MustRegister(later, tidetest.ApprovalSpec())
	if n, err := later.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("swept %d, %v", n, err)
	}
}
