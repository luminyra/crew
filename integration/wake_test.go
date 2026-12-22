//go:build integration

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/crew"
	"github.com/luminyra/tide"
)

// statements counts the statements sent to PostgreSQL, BEGIN and COMMIT
// included.
type statements struct{ n atomic.Int64 }

func (s *statements) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	s.n.Add(1)
	return ctx
}

func (s *statements) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// settled returns the count once it stops growing.
func (s *statements) settled() int64 {
	for last := s.n.Load(); ; {
		time.Sleep(200 * time.Millisecond)
		n := s.n.Load()
		if n == last {
			return n
		}
		last = n
	}
}

// The statements that a command for one executor costs do not grow with the
// executors waiting, nor do those of opening a session.
func TestIntegrationPostgresWakeStatements(t *testing.T) {
	d := postgres()
	var count statements
	d.open = func(t *testing.T) *sql.DB {
		dsn := os.Getenv("POSTGRES_DSN")
		if dsn == "" {
			t.Skip("set POSTGRES_DSN or run make integration")
		}
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Tracer = &count
		pool := stdlib.OpenDB(*cfg)
		pool.SetMaxOpenConns(16)
		t.Cleanup(func() { _ = pool.Close() })
		return pool
	}
	costs := map[int][2]int64{}
	for _, executors := range []int{1, 10, 50} {
		t.Run(fmt.Sprint(executors), func(t *testing.T) {
			f := d.fixture(t, true)
			engine, _ := tide.New(f.ts, tide.Config{})
			hub, err := crew.New(crew.Config{Engine: engine, Store: f.cs, Kinds: []crew.Kind{{Name: "job"}},
				MaxPollWait: time.Hour, PollInterval: time.Hour, HeartbeatTimeout: 2 * time.Hour, LeaseTTL: 3 * time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			got := make(chan string, executors)
			start := count.settled()
			for i := range executors {
				id := fmt.Sprint("e", i)
				o, err := hub.Open(ctx, id, crew.Open{})
				if err != nil {
					t.Fatal(err)
				}
				go func() {
					if b, err := hub.Poll(ctx, o.Session, 1, time.Hour); err == nil && len(b.Commands) == 1 {
						got <- id
					}
				}()
			}
			opened := count.settled()
			if _, err := hub.Enqueue(ctx, crew.Enqueue{Kind: "job", Executor: "e0"}); err != nil {
				t.Fatal(err)
			}
			if id := <-got; id != "e0" {
				t.Fatalf("delivered to %s", id)
			}
			costs[executors] = [2]int64{(opened - start) / int64(executors), count.settled() - opened}
		})
	}
	t.Logf("statements per session opened and per command: %v", costs)
	for n, c := range costs {
		if c != costs[1] {
			t.Errorf("%d executors: %d per session and %d per command, want %v as with one", n, c[0], c[1], costs[1])
		}
	}
}
