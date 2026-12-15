package crew_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/tide"
)

// An executor polls for a command, acknowledges it before starting, and
// reports its result. These are the calls the HTTP handler makes for it.
func ExampleHub() {
	ctx := context.Background()
	engine, _ := tide.New(tide.NewMemoryStore(), tide.Config{})
	hub, _ := crew.New(crew.Config{
		Engine: engine,
		Store:  crew.NewMemoryStore(),
		Kinds:  []crew.Kind{{Name: "shell.exec", Requires: []crew.Requirement{{Name: "shell"}}}},
	})

	cmd, _ := hub.Enqueue(ctx, crew.Enqueue{Kind: "shell.exec", Key: "req-42", Payload: map[string]string{"cmd": "uptime"}})

	opened, _ := hub.Open(ctx, "laptop-7", crew.Open{Capabilities: []crew.Capability{{Name: "shell", Version: "1.0"}}})
	batch, _ := hub.Poll(ctx, opened.Session, 4, 0)
	a := batch.Commands[0]
	ref := crew.Ref{Kind: a.Kind, ID: a.ID, Delivery: a.Delivery}
	_, _ = hub.Ack(ctx, opened.Session, ref)
	_, _ = hub.Finish(ctx, opened.Session, ref, crew.Result{ID: "result-1", State: crew.Succeeded, Output: []byte(`{"load":0.4}`)})

	got, _ := hub.Get(ctx, "shell.exec", cmd.ID)
	fmt.Println(got.State, string(got.Output), got.Holder)
	// Output: succeeded {"load":0.4} laptop-7
}

// A new session of the same executor fences the old one: the late result
// of the process it replaced is refused.
func ExampleHub_Open() {
	ctx := context.Background()
	engine, _ := tide.New(tide.NewMemoryStore(), tide.Config{})
	hub, _ := crew.New(crew.Config{Engine: engine, Store: crew.NewMemoryStore(), Kinds: []crew.Kind{{Name: "deploy"}}})
	_, _ = hub.Enqueue(ctx, crew.Enqueue{Kind: "deploy"})

	old, _ := hub.Open(ctx, "runner-1", crew.Open{})
	a := must(hub.Poll(ctx, old.Session, 1, 0)).Commands[0]
	ref := crew.Ref{Kind: a.Kind, ID: a.ID, Delivery: a.Delivery}
	_, _ = hub.Ack(ctx, old.Session, ref)

	next, _ := hub.Open(ctx, "runner-1", crew.Open{}) // the process restarted
	_, err := hub.Finish(ctx, old.Session, ref, crew.Result{ID: "r", State: crew.Succeeded})
	got, _ := hub.Get(ctx, "deploy", a.ID)
	fmt.Println(next.Session.Generation, next.Fenced, err != nil, got.State)
	// Output: 2 1 true unknown
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// A Worker runs commands with a handler, here over HTTP long polling
// against a hub served by httptest.
func ExampleWorker() {
	engine, _ := tide.New(tide.NewMemoryStore(), tide.Config{})
	hub, _ := crew.New(crew.Config{Engine: engine, Store: crew.NewMemoryStore(), Kinds: []crew.Kind{{Name: "greet", Idempotent: true}}})
	// In production quay authenticates the executor; here a header names it.
	handler := hub.Handler(crew.HandlerConfig{Identify: func(r *http.Request) (string, error) {
		return r.Header.Get("X-Executor"), nil
	}})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	w := &crew.Worker{
		URL:    srv.URL,
		Header: http.Header{"X-Executor": {"worker-1"}},
		Handler: func(ctx context.Context, job *crew.Job) (any, error) {
			var name string
			if err := job.Decode(&name); err != nil {
				return nil, err
			}
			return "hello, " + name, nil
		},
	}
	go func() { done <- w.Run(ctx) }()

	cmd, _ := hub.Enqueue(context.Background(), crew.Enqueue{Kind: "greet", Payload: "Ada"})
	for {
		got, _ := hub.Get(context.Background(), "greet", cmd.ID)
		if got.Finished() {
			fmt.Println(got.State, string(got.Output))
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	fmt.Println(<-done)
	// Output:
	// succeeded "hello, Ada"
	// <nil>
}
