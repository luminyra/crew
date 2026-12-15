//go:build integration

package integration

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/cask"
	"github.com/luminyra/crew"
	"github.com/luminyra/crew/crewtest"
	"github.com/luminyra/tide"
)

func postgres() database {
	return database{
		dialect:  cask.Postgres,
		postgres: true,
		open: func(t *testing.T) *sql.DB {
			dsn := os.Getenv("POSTGRES_DSN")
			if dsn == "" {
				t.Skip("set POSTGRES_DSN or run make integration")
			}
			pool, err := sql.Open("pgx", dsn)
			if err != nil {
				t.Fatal(err)
			}
			pool.SetMaxOpenConns(16)
			t.Cleanup(func() { _ = pool.Close() })
			if err := pool.PingContext(t.Context()); err != nil {
				t.Fatal(err)
			}
			return pool
		},
	}
}

func TestIntegrationPostgres(t *testing.T) {
	crewtest.Run(t, postgres().harness())
}

func TestIntegrationPostgresUpgrade(t *testing.T) {
	testUpgrade(t, postgres())
}

func TestIntegrationPostgresWorker(t *testing.T) {
	testWorker(t, postgres())
}

// Two replicas poll for many executors at once: every command is
// delivered to exactly one session, and each is acknowledged once.
func TestIntegrationPostgresReplicasRace(t *testing.T) {
	ctx := t.Context()
	d := postgres()
	d.fixture(t, true)
	var hubs []*crew.Hub
	for range 2 {
		f := d.fixture(t, false)
		engine, _ := tide.New(f.ts, tide.Config{})
		hub, err := crew.New(crew.Config{Engine: engine, Store: f.cs, Kinds: []crew.Kind{{Name: "job"}}})
		if err != nil {
			t.Fatal(err)
		}
		hubs = append(hubs, hub)
	}
	const commands = 60
	for range commands {
		if _, err := hubs[0].Enqueue(ctx, crew.Enqueue{Kind: "job"}); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	seen := map[string]string{}
	var wg sync.WaitGroup
	for i := range 6 {
		hub := hubs[i%2]
		executor := "e" + string(rune('a'+i))
		wg.Go(func() {
			o, err := hub.Open(ctx, executor, crew.Open{})
			if err != nil {
				t.Error(err)
				return
			}
			for {
				b, err := hub.Poll(ctx, o.Session, 3, 0)
				if err != nil {
					t.Error(err)
					return
				}
				if len(b.Commands) == 0 {
					return
				}
				for _, c := range b.Commands {
					r := crew.Ref{Kind: c.Kind, ID: c.ID, Delivery: c.Delivery}
					mu.Lock()
					if other, dup := seen[c.ID]; dup {
						t.Errorf("%s delivered to %s and %s", c.ID, other, executor)
					}
					seen[c.ID] = executor
					mu.Unlock()
					if _, err := hub.Finish(ctx, o.Session, r, crew.Result{ID: c.ID, State: crew.Succeeded}); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
	if len(seen) != commands {
		t.Fatalf("%d of %d commands delivered", len(seen), commands)
	}
}

// A session that is being replaced cannot slip a result in: Open and
// Finish serialize on the executor row.
func TestIntegrationPostgresFenceRace(t *testing.T) {
	ctx := t.Context()
	d := postgres()
	d.fixture(t, true)
	f := d.fixture(t, false)
	engine, _ := tide.New(f.ts, tide.Config{})
	hub, err := crew.New(crew.Config{Engine: engine, Store: f.cs, Kinds: []crew.Kind{{Name: "job"}}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		c, _ := hub.Enqueue(ctx, crew.Enqueue{Kind: "job"})
		o, _ := hub.Open(ctx, "e1", crew.Open{})
		b, _ := hub.Poll(ctx, o.Session, 1, 0)
		r := crew.Ref{Kind: "job", ID: c.ID, Delivery: b.Commands[0].Delivery}
		if _, err := hub.Ack(ctx, o.Session, r); err != nil {
			t.Fatal(err)
		}
		var finishErr error
		var wg sync.WaitGroup
		wg.Go(func() { _, finishErr = hub.Finish(ctx, o.Session, r, crew.Result{ID: "r", State: crew.Succeeded}) })
		wg.Go(func() {
			if i%2 == 0 {
				time.Sleep(time.Millisecond)
			}
			if _, err := hub.Open(context.WithoutCancel(ctx), "e1", crew.Open{}); err != nil {
				t.Error(err)
			}
		})
		wg.Wait()
		got, _ := hub.Get(ctx, "job", c.ID)
		switch {
		case finishErr == nil && got.State != crew.Succeeded:
			t.Fatalf("accepted result but command %+v", got)
		case finishErr != nil && got.State != crew.Unknown:
			t.Fatalf("refused result (%v) but command %+v", finishErr, got)
		}
	}
}

// Two first sessions of a new executor at once get different generations.
func TestIntegrationPostgresFirstOpenRace(t *testing.T) {
	ctx := t.Context()
	d := postgres()
	d.fixture(t, true)
	f := d.fixture(t, false)
	engine, _ := tide.New(f.ts, tide.Config{})
	hub, err := crew.New(crew.Config{Engine: engine, Store: f.cs, Kinds: []crew.Kind{{Name: "job"}}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		id := "fresh-" + string(rune('a'+i))
		gens := make([]int64, 2)
		var wg sync.WaitGroup
		for j := range 2 {
			wg.Go(func() {
				o, err := hub.Open(ctx, id, crew.Open{})
				if err != nil {
					t.Error(err)
					return
				}
				gens[j] = o.Session.Generation
			})
		}
		wg.Wait()
		if gens[0] == gens[1] {
			t.Fatalf("both sessions got generation %d", gens[0])
		}
	}
}
