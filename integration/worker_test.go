package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/resil"
	"github.com/luminyra/tide"
	"github.com/luminyra/trans/ws"
)

// node is one server process: an engine, a hub and a sweeper on the
// fixture's database.
type node struct {
	engine *tide.Engine
	hub    *crew.Hub
	stop   context.CancelFunc
	done   chan struct{}
}

func startNode(t *testing.T, d database) (*node, *fixture) {
	t.Helper()
	f := d.fixture(t, false)
	engine, err := tide.New(f.ts, tide.Config{})
	if err != nil {
		t.Fatal(err)
	}
	hub, err := crew.New(crew.Config{
		Engine: engine, Store: f.cs, Topic: "crew.done",
		Kinds:      []crew.Kind{{Name: "job", Idempotent: true}, {Name: "once"}},
		AckTimeout: time.Second, LeaseTTL: 4 * time.Second, HeartbeatTimeout: 3 * time.Second,
		MaxPollWait: 300 * time.Millisecond, PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &node{engine: engine, hub: hub, stop: cancel, done: make(chan struct{})}
	go func() {
		defer close(n.done)
		for ctx.Err() == nil {
			_, _ = engine.Sweep(ctx)
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	t.Cleanup(n.close)
	return n, f
}

func (n *node) close() {
	n.stop()
	<-n.done
}

// swap serves the current node's handler, so a test can restart the
// server behind one URL.
type swap struct{ h atomic.Pointer[http.Handler] }

func (s *swap) ServeHTTP(w http.ResponseWriter, r *http.Request) { (*s.h.Load()).ServeHTTP(w, r) }

func (s *swap) set(n *node, wss *ws.Server) {
	h := http.Handler(n.hub.Handler(crew.HandlerConfig{WebSocket: wss, Identify: func(r *http.Request) (string, error) {
		return r.Header.Get("X-Executor"), nil
	}}))
	s.h.Store(&h)
}

func waitState(t *testing.T, hub func() *crew.Hub, c crew.Command, want crew.State) crew.Command {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		got, err := hub().Get(t.Context(), c.Kind, c.ID)
		if err == nil && got.State == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("command %+v (%v), want %s", got, err, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// testWorker runs the Go worker against d in both modes, through a
// restart of the server in the middle of a command.
func testWorker(t *testing.T, d database) {
	for _, webSocket := range []bool{false, true} {
		name := "LongPoll"
		if webSocket {
			name = "WebSocket"
		}
		t.Run(name, func(t *testing.T) {
			d.fixture(t, true)
			n, f := startNode(t, d)
			var current atomic.Pointer[crew.Hub]
			current.Store(n.hub)
			hub := func() *crew.Hub { return current.Load() }
			wss := &ws.Server{}
			sw := &swap{}
			sw.set(n, wss)
			srv := httptest.NewServer(sw)
			defer srv.Close()
			defer wss.Shutdown(context.Background())

			release := make(chan struct{})
			sessions := make(chan int64, 8)
			w := &crew.Worker{
				URL: srv.URL, Header: http.Header{"X-Executor": {"e1"}}, WebSocket: webSocket, Concurrency: 2,
				Backoff:   resil.Retry{Delay: 10 * time.Millisecond, MaxDelay: 100 * time.Millisecond},
				OnSession: func(g int64) { sessions <- g },
				Handler: func(ctx context.Context, job *crew.Job) (any, error) {
					if job.Kind == "once" {
						select {
						case <-release:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return map[string]string{"id": job.ID}, nil
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- w.Run(ctx) }()
			first := <-sessions

			quick, err := hub().Enqueue(t.Context(), crew.Enqueue{Kind: "job", Key: "a"})
			if err != nil {
				t.Fatal(err)
			}
			waitState(t, hub, quick, crew.Succeeded)
			long, _ := hub().Enqueue(t.Context(), crew.Enqueue{Kind: "once"})
			waitState(t, hub, long, crew.Running)

			// Restart: a new engine and hub on the same database replace the
			// old ones behind the same URL. The session lives on.
			n.close()
			wss.Drain()
			n2, _ := startNode(t, d)
			current.Store(n2.hub)
			wss2 := &ws.Server{}
			defer wss2.Shutdown(context.Background())
			sw.set(n2, wss2)
			close(release)
			got := waitState(t, hub, long, crew.Succeeded)
			if got.Attempts != 1 || got.Holder != "e1" {
				t.Fatalf("command %+v", got)
			}
			after, _ := hub().Enqueue(t.Context(), crew.Enqueue{Kind: "job"})
			waitState(t, hub, after, crew.Succeeded)
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if e, _ := hub().Executor(t.Context(), "e1"); e.Open || e.Generation < first {
				t.Fatalf("executor %+v", e)
			}
			if msgs := f.staged(t); len(msgs) != 3 {
				t.Fatalf("%d notices", len(msgs))
			}
		})
	}
}
