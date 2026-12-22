//go:build integration

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/luminyra/cask"
	"github.com/luminyra/crew"
	"github.com/luminyra/tide"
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
	benchmarkSQL(b, tables, func(b *testing.B, db *cask.DB) {
		ctx := b.Context()
		ts, err := tide.NewSQLStore(db, tide.SQLConfig{})
		if err != nil {
			b.Fatal(err)
		}
		cs, err := crew.NewSQLStore(db, crew.SQLConfig{})
		if err != nil {
			b.Fatal(err)
		}
		for _, stmt := range append(ts.Schema(), cs.Schema()...) {
			if _, err := db.Exec(ctx, stmt); err != nil {
				b.Fatal(err)
			}
		}
		engine, err := tide.New(ts, tide.Config{})
		if err != nil {
			b.Fatal(err)
		}
		hub, err := crew.New(crew.Config{Engine: engine, Store: cs, Kinds: []crew.Kind{{Name: "job"}}})
		if err != nil {
			b.Fatal(err)
		}
		var session crew.Session
		for i := range 100 {
			o, err := hub.Open(ctx, fmt.Sprintf("e%03d", i), crew.Open{Capabilities: []crew.Capability{{Name: "echo"}, {Name: "shell"}}})
			if err != nil {
				b.Fatal(err)
			}
			session = o.Session
		}
		b.Run("executor", func(b *testing.B) {
			for b.Loop() {
				if _, err := hub.Executor(ctx, "e007"); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("executors100", func(b *testing.B) {
			for b.Loop() {
				if got, err := hub.Executors(ctx, "", 100); err != nil || len(got) != 100 {
					b.Fatal(len(got), err)
				}
			}
		})
		b.Run("heartbeat", func(b *testing.B) {
			for b.Loop() {
				if _, err := hub.Heartbeat(ctx, session); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}
