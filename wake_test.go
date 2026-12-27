package crew

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/tide"
)

// pollCounter counts the polls of each executor: every poll reads the
// executor's interrupts once.
type pollCounter struct {
	*MemoryStore
	mu    sync.Mutex
	polls map[string]int
}

func (s *pollCounter) interrupts(ctx context.Context, executor string) ([]interrupt, error) {
	s.mu.Lock()
	s.polls[executor]++
	s.mu.Unlock()
	return s.MemoryStore.interrupts(ctx, executor)
}

// since returns the polls after the previous call.
func (s *pollCounter) since() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.polls
	s.polls = map[string]int{}
	return out
}

// Events wake the polls of the executor they concern, and no others.
func TestWakesOnlyTheExecutorConcerned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store := &pollCounter{MemoryStore: NewMemoryStore(), polls: map[string]int{}}
		engine, err := tide.New(tide.NewMemoryStore(), tide.Config{})
		if err != nil {
			t.Fatal(err)
		}
		h, err := New(Config{Engine: engine, Store: store, Kinds: []Kind{{Name: "job"}},
			MaxPollWait: time.Hour, PollInterval: time.Hour, HeartbeatTimeout: 2 * time.Hour, LeaseTTL: 3 * time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		type result struct {
			b   Batch
			err error
		}
		results := map[string]chan result{}
		sessions := map[string]Session{}
		// wait opens a long poll of the executor's session.
		wait := func(id string) {
			ch := make(chan result, 1)
			results[id] = ch
			s := sessions[id]
			go func() {
				b, err := h.Poll(ctx, s, 1, time.Hour)
				ch <- result{b, err}
			}()
			synctest.Wait()
		}
		open := func(id string) {
			o, err := h.Open(ctx, id, Open{})
			if err != nil {
				t.Fatal(err)
			}
			sessions[id] = o.Session
			synctest.Wait()
		}
		polled := func(what string, want map[string]int) {
			t.Helper()
			synctest.Wait()
			if got := store.since(); !maps.Equal(got, want) {
				t.Errorf("%s: polls %v, want %v", what, got, want)
			}
		}
		for _, id := range []string{"e1", "e2", "e3"} {
			open(id)
			wait(id)
		}
		store.since()

		// A command for one executor.
		c, err := h.Enqueue(ctx, Enqueue{Kind: "job", Executor: "e1"})
		if err != nil {
			t.Fatal(err)
		}
		polled("targeted command", map[string]int{"e1": 1})
		if r := <-results["e1"]; r.err != nil || len(r.b.Commands) != 1 || r.b.Commands[0].ID != c.ID {
			t.Fatalf("targeted command: %+v", r)
		}
		if _, err := h.Ack(ctx, sessions["e1"], Ref{Kind: "job", ID: c.ID, Delivery: 1}); err != nil {
			t.Fatal(err)
		}
		// Canceling a command that is running, and one still in the queue.
		wait("e1")
		store.since()
		if _, err := h.Cancel(ctx, "job", c.ID, "stop"); err != nil {
			t.Fatal(err)
		}
		polled("cancel", map[string]int{"e1": 1})
		if r := <-results["e1"]; len(r.b.Interrupts) != 1 {
			t.Fatalf("cancel: %+v", r)
		}
		if err := h.AckInterrupt(ctx, sessions["e1"], Ref{Kind: "job", ID: c.ID, Delivery: 1}); err != nil {
			t.Fatal(err)
		}
		if c, err = h.Enqueue(ctx, Enqueue{Kind: "job", Executor: "offline"}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.Cancel(ctx, "job", c.ID, "stop"); err != nil {
			t.Fatal(err)
		}
		wait("e1")
		store.since()

		if err := h.Drain(ctx, "e2"); err != nil {
			t.Fatal(err)
		}
		polled("drain", map[string]int{"e2": 1})
		if r := <-results["e2"]; !r.b.Draining {
			t.Fatalf("drain: %+v", r)
		}
		// A new session ends the poll of the one it replaces at once.
		open("e1")
		polled("open", map[string]int{"e1": 1}) // Open's own read
		if r := <-results["e1"]; !errors.Is(r.err, ErrStaleSession) {
			t.Fatalf("fenced poll: %+v", r)
		}
		open("e2")
		wait("e1")
		wait("e2")
		store.since()

		// A command for anyone wakes everyone; one of them gets it.
		if _, err := h.Enqueue(ctx, Enqueue{Kind: "job"}); err != nil {
			t.Fatal(err)
		}
		polled("shared command", map[string]int{"e1": 1, "e2": 1, "e3": 1})

		// Closing the sessions ends their polls and leaves no waiter behind.
		for _, s := range sessions {
			if err := h.Close(ctx, s, "bye"); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		for id, ch := range results {
			select {
			case <-ch:
			default:
				t.Errorf("the poll of %s outlived its session", id)
			}
		}
		if len(h.waiters) != 0 {
			t.Errorf("waiters left: %v", h.waiters)
		}
	})
}

func TestGroupWake(t *testing.T) {
	engine, err := tide.New(tide.NewMemoryStore(), tide.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Engine: engine, Store: NewMemoryStore(), Kinds: []Kind{{Name: "job"}}}
	cfg.SetExecutorGroup("a", "both")
	cfg.SetExecutorGroup("b", "both")
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.SetExecutorGroup("b", "elsewhere") // New took a snapshot
	a, stopA := h.waiter("a")
	defer stopA()
	b, stopB := h.waiter("b")
	defer stopB()
	other, stopOther := h.waiter("other")
	defer stopOther()
	if _, err := h.Enqueue(t.Context(), Enqueue{Kind: "job", Executor: "both"}); err != nil {
		t.Fatal(err)
	}
	if len(a) != 1 || len(b) != 1 || len(other) != 0 {
		t.Fatal("expected wake for both members and nobody else")
	}
}

// blockedPoll models the long poll that keeps receiving interrupts while
// a worker has no free slots.
type blockedPoll struct {
	link
	waiting chan int
}

func (l blockedPoll) poll(ctx context.Context, max int, _ time.Duration) (wireBatch, error) {
	l.waiting <- max
	if max == 0 {
		<-ctx.Done()
		return wireBatch{}, errLinkDown
	}
	return wireBatch{}, nil
}

func TestWorkerPollsAgainOnFreeSlot(t *testing.T) {
	job := &Job{ID: "first"}
	r := &run{w: &Worker{Concurrency: 1}, changed: make(chan struct{}), jobs: map[string]*jobState{job.ID: {job: job}}}
	l := blockedPoll{waiting: make(chan int, 1)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := r.poll(ctx, l, time.Minute)
		done <- err
	}()
	if got := <-l.waiting; got != 0 {
		t.Fatalf("busy worker polled for %d", got)
	}
	r.forget(job)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := r.poll(ctx, l, time.Minute); err != nil || <-l.waiting != 1 {
		t.Fatalf("free slot not offered: %v", err)
	}
}
