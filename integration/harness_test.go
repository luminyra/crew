package integration

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/crew"
	"github.com/luminyra/crew/crewtest"
	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
)

// stagingOutbox stages messages in a plain table of the same transaction,
// as dove/outbox does, so tests can read what committed.
type stagingOutbox struct{ postgres bool }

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

func (o *stagingOutbox) Wake() {}

// database opens one database for a test.
type database struct {
	open     func(t *testing.T) *sql.DB
	dialect  cask.Dialect
	postgres bool
}

// fixture is a pair of stores on one schema.
type fixture struct {
	pool *sql.DB
	db   *cask.DB
	ts   *tide.SQLStore
	cs   *crew.SQLStore
}

var tables = []string{"tide_process", "crew_executor", "crew_hold", "crew_interrupt", "staged"} // crew_hold: v0.1

func (d database) fixture(t *testing.T, fresh bool) *fixture {
	t.Helper()
	pool := d.open(t)
	db, err := cask.New(pool, cask.Config{Dialect: d.dialect})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{pool: pool, db: db}
	if f.ts, err = tide.NewSQLStore(db, tide.SQLConfig{Outbox: &stagingOutbox{postgres: d.postgres}}); err != nil {
		t.Fatal(err)
	}
	if f.cs, err = crew.NewSQLStore(db, crew.SQLConfig{}); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if fresh {
		for _, table := range tables {
			if _, err := pool.ExecContext(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
				t.Fatal(err)
			}
		}
	}
	seq := "seq INTEGER PRIMARY KEY AUTOINCREMENT"
	if d.postgres {
		seq = "seq BIGSERIAL PRIMARY KEY"
	}
	stmts := append(f.ts.Schema(), f.cs.Schema()...)
	stmts = append(stmts, "CREATE TABLE IF NOT EXISTS staged ("+seq+", topic TEXT NOT NULL, msg_key TEXT NOT NULL)")
	for range 2 { // the schema can be applied again
		for _, stmt := range stmts {
			if _, err := pool.ExecContext(ctx, stmt); err != nil {
				t.Fatal(stmt, err)
			}
		}
	}
	return f
}

// testUpgrade upgrades crew v0.1 tables, holding a hold and an interrupt,
// and checks that the hub works on them.
func testUpgrade(t *testing.T, d database) {
	ctx := t.Context()
	pool := d.open(t)
	for _, table := range tables {
		if _, err := pool.ExecContext(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
			t.Fatal(err)
		}
	}
	bigint, ts := "BIGINT", "TIMESTAMPTZ"
	now := any(time.Now().UTC())
	if !d.postgres {
		bigint, ts, now = "INTEGER", "INTEGER", time.Now().UnixMicro()
	}
	for _, stmt := range []string{
		`CREATE TABLE crew_hold (command_id TEXT PRIMARY KEY, kind TEXT NOT NULL, executor TEXT NOT NULL,
	generation ` + bigint + ` NOT NULL, delivery ` + bigint + ` NOT NULL, state TEXT NOT NULL, since ` + ts + ` NOT NULL)`,
		`CREATE INDEX crew_hold_executor ON crew_hold (executor, command_id)`,
		`CREATE TABLE crew_interrupt (command_id TEXT PRIMARY KEY, kind TEXT NOT NULL, executor TEXT NOT NULL,
	generation ` + bigint + ` NOT NULL, delivery ` + bigint + ` NOT NULL, reason TEXT NOT NULL DEFAULT '',
	requested_at ` + ts + ` NOT NULL)`,
		`CREATE INDEX crew_interrupt_executor ON crew_interrupt (executor, command_id)`,
	} {
		if _, err := pool.ExecContext(ctx, stmt); err != nil {
			t.Fatal(stmt, err)
		}
	}
	insert := "INSERT INTO crew_interrupt VALUES ('old', 'job', 'e1', 1, 1, 'stop', $1)"
	if !d.postgres {
		insert = strings.ReplaceAll(insert, "$1", "?")
	}
	if _, err := pool.ExecContext(ctx, insert, now); err != nil {
		t.Fatal(err)
	}
	f := d.fixture(t, false)
	for _, stmt := range f.cs.Upgrade() {
		if _, err := pool.ExecContext(ctx, stmt); err != nil {
			t.Fatal(stmt, err)
		}
	}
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
	b, err := hub.Poll(ctx, o.Session, 1, 0)
	if err != nil || len(b.Commands) != 1 {
		t.Fatalf("poll %+v %v", b, err)
	}
	if _, err := hub.Cancel(ctx, "job", c.ID, "stop"); err != nil {
		t.Fatal(err)
	}
	b, err = hub.Poll(ctx, o.Session, 0, 0)
	if err != nil || len(b.Interrupts) != 1 || b.Interrupts[0].ID != c.ID || b.Interrupts[0].Delivery != 1 {
		t.Fatalf("poll %+v %v", b, err)
	}
	var n int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM crew_interrupt").Scan(&n); err != nil || n != 1 {
		t.Fatalf("interrupts %d %v", n, err)
	}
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

// harness runs crewtest on d, one fresh schema per test.
func (d database) harness() crewtest.Harness {
	var mu sync.Mutex
	fixtures := map[tide.Store]*fixture{}
	keep := func(f *fixture) (tide.Store, crew.Store) {
		mu.Lock()
		defer mu.Unlock()
		fixtures[f.ts] = f
		return f.ts, f.cs
	}
	return crewtest.Harness{
		Stores: func(t *testing.T) (tide.Store, crew.Store) { return keep(d.fixture(t, true)) },
		Reopen: func(t *testing.T, _ tide.Store, _ crew.Store) (tide.Store, crew.Store) {
			return keep(d.fixture(t, false))
		},
		Staged: func(t *testing.T, s tide.Store) []dove.Message {
			mu.Lock()
			f := fixtures[s]
			mu.Unlock()
			return f.staged(t)
		},
	}
}
