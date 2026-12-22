package integration

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/luminyra/cask"
	"github.com/luminyra/crew"
	"github.com/luminyra/crew/crewtest"
	"github.com/luminyra/tide"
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
				path = filepath.Join(t.TempDir(), "crew.sqlite")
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

func TestSQLite(t *testing.T) {
	crewtest.Run(t, sqlite().harness())
}

func TestSQLiteWorker(t *testing.T) {
	testWorker(t, sqlite())
}

func TestSQLiteInvalid(t *testing.T) {
	if _, err := crew.NewSQLStore(nil, crew.SQLConfig{}); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("nil DB: %v", err)
	}
	f := sqlite().fixture(t, true)
	for _, prefix := range []string{"a.b.c", "bad-name", "1abc", "a."} {
		if _, err := crew.NewSQLStore(f.db, crew.SQLConfig{Prefix: prefix}); !errors.Is(err, crew.ErrInvalid) {
			t.Errorf("prefix %q: %v", prefix, err)
		}
	}
	if _, err := crew.NewSQLStore(f.db, crew.SQLConfig{Prefix: "main.jobs_"}); err != nil {
		t.Fatal(err)
	}
	// The tables join the caller's transaction.
	other, err := crew.NewSQLStore(f.db, crew.SQLConfig{Prefix: "other_"})
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("roll back")
	if err := f.db.Tx(t.Context(), func(ctx context.Context) error {
		return errors.Join(other.CreateTables(ctx), rollback)
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if n, err := f.db.Get[int](t.Context(), "SELECT count(*) FROM sqlite_master WHERE name LIKE 'other_%'"); err != nil || n != 0 {
		t.Fatalf("%d tables outlive the transaction, %v", n, err)
	}
	my, _ := cask.New(f.pool, cask.Config{Dialect: cask.MySQL(nil)})
	if _, err := crew.NewSQLStore(my, crew.SQLConfig{}); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("mysql: %v", err)
	}
}

// Broken tables surface as errors from every operation, never as panics
// or silent success.
func TestSQLiteStoreErrors(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		table, replace string
	}{
		{"crew_interrupt", ""},
		{"crew_executor", ""},
		{"crew_interrupt", "CREATE TABLE crew_interrupt (command_id TEXT, kind TEXT, executor TEXT, delivery TEXT, reason TEXT, requested_at TEXT)"},
		{"crew_executor", "CREATE TABLE crew_executor (id TEXT, generation TEXT, open INTEGER, draining INTEGER, capabilities TEXT, info TEXT, leaving TEXT, opened_at TEXT, seen_at TEXT, closed_at TEXT)"},
	} {
		f := sqlite().fixture(t, true)
		engine, _ := tide.New(f.ts, tide.Config{})
		hub, err := crew.New(crew.Config{Engine: engine, Store: f.cs, Kinds: []crew.Kind{{Name: "job"}}})
		if err != nil {
			t.Fatal(err)
		}
		o, err := hub.Open(ctx, "e1", crew.Open{})
		if err != nil {
			t.Fatal(err)
		}
		c, _ := hub.Enqueue(ctx, crew.Enqueue{Kind: "job"})
		b, _ := hub.Poll(ctx, o.Session, 1, 0)
		if _, err := f.pool.ExecContext(ctx, "DROP TABLE "+tc.table); err != nil {
			t.Fatal(err)
		}
		if tc.replace != "" {
			if _, err := f.pool.ExecContext(ctx, tc.replace); err != nil {
				t.Fatal(err)
			}
			if _, err := f.pool.ExecContext(ctx, "INSERT INTO "+tc.table+" VALUES ('x', 'job', 'e1', 'bad', 'x', 'bad'"+
				map[bool]string{true: ", 'x', 'x', 'x', 'x')", false: ")"}[tc.table == "crew_executor"]); err != nil {
				t.Fatal(err)
			}
		}
		failures := 0
		count := func(err error) {
			if err != nil {
				failures++
			}
		}
		_, err = hub.Open(ctx, "e1", crew.Open{})
		count(err)
		_, err = hub.Poll(ctx, o.Session, 1, 0)
		count(err)
		_, err = hub.Executors(ctx, "", 10)
		count(err)
		_, err = hub.Executor(ctx, "x")
		count(err)
		if len(b.Commands) == 1 {
			_, err = hub.Ack(ctx, o.Session, crew.Ref{Kind: "job", ID: c.ID, Delivery: 1})
			count(err)
		}
		_, err = hub.Cancel(ctx, "job", c.ID, "")
		count(err)
		if failures == 0 {
			t.Errorf("%s %q: no operation failed", tc.table, tc.replace)
		}
	}
}
