//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/tide"
	"github.com/luminyra/tide/tidetest"
)

// benchmarkSQL runs fn on tables of its own in a SQLite file and in
// PostgreSQL.
func benchmarkSQL(b *testing.B, tables []string, fn func(b *testing.B, db *cask.DB)) {
	for _, bc := range []struct {
		name, driver, dsn string
		dialect           cask.Dialect
	}{
		{"sqlite", "sqlite", "file:" + filepath.Join(b.TempDir(), "bench.sqlite") + "?_pragma=busy_timeout(5000)&_pragma=synchronous(0)", cask.SQLite},
		{"postgres", "pgx", os.Getenv("POSTGRES_DSN"), cask.Postgres},
	} {
		b.Run(bc.name, func(b *testing.B) {
			if bc.dsn == "" {
				b.Skip("set POSTGRES_DSN")
			}
			pool, err := sql.Open(bc.driver, bc.dsn)
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			pool.SetMaxOpenConns(1)
			drop := func() {
				for _, table := range tables {
					if _, err := pool.ExecContext(context.WithoutCancel(b.Context()), "DROP TABLE IF EXISTS "+table); err != nil {
						b.Fatal(err)
					}
				}
			}
			drop()
			defer drop()
			db, err := cask.New(pool, cask.Config{Dialect: bc.dialect})
			if err != nil {
				b.Fatal(err)
			}
			fn(b, db)
		})
	}
}

func BenchmarkSQL(b *testing.B) {
	benchmarkSQL(b, []string{"tide_process"}, func(b *testing.B, db *cask.DB) {
		ctx := b.Context()
		s, err := tide.NewSQLStore(db, tide.SQLConfig{})
		if err != nil {
			b.Fatal(err)
		}
		for _, stmt := range s.Schema() {
			if _, err := db.Exec(ctx, stmt); err != nil {
				b.Fatal(err)
			}
		}
		engine, err := tide.New(s, tide.Config{})
		if err != nil {
			b.Fatal(err)
		}
		jobs := tide.MustRegister(engine, tidetest.JobSpec())
		var id string
		for i := range 200 {
			p, err := jobs.Start(ctx, tide.Start[tidetest.Job]{Subject: fmt.Sprint("s", i%10), Labels: []string{"arm64", "linux"}, Data: tidetest.Job{Command: "c"}})
			if err != nil {
				b.Fatal(err)
			}
			id = p.ID
		}
		b.Run("get", func(b *testing.B) {
			for b.Loop() {
				if _, err := jobs.Get(ctx, id); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("list100", func(b *testing.B) {
			for b.Loop() {
				if got, err := jobs.List(ctx, tide.Query{Limit: 100}); err != nil || len(got.Items) != 100 {
					b.Fatal(len(got.Items), err)
				}
			}
		})
		// Reads every candidate of ten subjects and takes none.
		b.Run("claim200", func(b *testing.B) {
			miss := tide.Claim[tidetest.Job]{Event: "start", Owner: "w", TTL: time.Minute, Filter: tide.Filter[tidetest.Job]{Subjects: []string{"s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9"},
				Match: func(tide.Process[tidetest.Job]) bool { return false }, Scan: 200}}
			for b.Loop() {
				if _, err := jobs.ClaimNextWith(ctx, miss); !errors.Is(err, tide.ErrNoWork) {
					b.Fatal(err)
				}
			}
		})
		b.Run("start", func(b *testing.B) {
			for b.Loop() {
				if _, err := jobs.Start(ctx, tide.Start[tidetest.Job]{Data: tidetest.Job{Command: "c"}}); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}
