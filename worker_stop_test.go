package crew

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// bench runs a worker against a hub and records what the hub sees.
type bench struct {
	hub      *Hub
	store    *MemoryStore
	polls    atomic.Int32
	sessions chan int64

	mu     sync.Mutex
	events []Event
}

// startBench runs w in the background; stop ends it and waits for Run.
func startBench(t *testing.T, w *Worker) (b *bench, stop func()) {
	t.Helper()
	b = &bench{store: NewMemoryStore(), sessions: make(chan int64, 8)}
	b.hub, _, _ = newTestHub(t, b.store, func(_ context.Context, e Event) {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.events = append(b.events, e)
	})
	b.hub.cfg.Now = time.Now
	handler := b.hub.Handler(HandlerConfig{Identify: func(*http.Request) (string, error) { return "e1", nil }})
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/poll") {
			b.polls.Add(1)
		}
		handler.ServeHTTP(rw, r)
	}))
	w.URL, w.Logger, w.Backoff = srv.URL, quiet, fastRetry
	w.OnSession = func(gen int64) { b.sessions <- gen }
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(func() {
		stop()
		srv.CloseClientConnections()
		srv.Close()
	})
	<-b.sessions
	return b, stop
}

func (b *bench) enqueue(t *testing.T, kind string) Command {
	t.Helper()
	c, err := b.hub.Enqueue(t.Context(), Enqueue{Kind: kind})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (b *bench) state(t *testing.T, c Command) State {
	t.Helper()
	got, err := b.hub.Get(t.Context(), c.Kind, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	return got.State
}

// acked reports whether the hub saw the interrupt of the command
// acknowledged.
func (b *bench) acked(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(b.events, func(e Event) bool { return e.Type == InterruptAcked && e.Command == id })
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// stubborn handles "shell" commands: it reports when its context ends, and
// returns only when released. Other kinds return at once.
type stubborn struct {
	started  chan string
	canceled chan error
	release  chan struct{}
	ended    <-chan struct{} // releases the handlers of a failed test
}

func newStubborn(t *testing.T) *stubborn {
	return &stubborn{started: make(chan string, 8), canceled: make(chan error, 8), release: make(chan struct{}), ended: t.Context().Done()}
}

func (s *stubborn) handle(ctx context.Context, job *Job) (any, error) {
	if job.Kind != "shell" {
		return "ok", nil
	}
	s.started <- job.ID
	<-ctx.Done()
	s.canceled <- context.Cause(ctx)
	select {
	case <-s.release:
	case <-s.ended:
	}
	return nil, ctx.Err()
}

func bothModes(t *testing.T, fn func(t *testing.T, webSocket bool)) {
	for name, webSocket := range map[string]bool{"LongPoll": false, "WebSocket": true} {
		t.Run(name, func(t *testing.T) { fn(t, webSocket) })
	}
}

// The hub learns that a command stopped only once its handler returned.
// Meanwhile the worker takes commands and other interrupts, without polling
// in a tight loop.
func TestInterruptAckedOnceHandlerReturned(t *testing.T) {
	bothModes(t, func(t *testing.T, webSocket bool) {
		s := newStubborn(t)
		b, _ := startBench(t, &Worker{WebSocket: webSocket, Concurrency: 3, Handler: s.handle})
		cancel := func(c Command) {
			t.Helper()
			if _, err := b.hub.Cancel(t.Context(), c.Kind, c.ID, "stop"); err != nil {
				t.Fatal(err)
			}
			if cause := <-s.canceled; !errors.Is(cause, ErrInterrupted) {
				t.Fatalf("cause %v", cause)
			}
		}
		first := b.enqueue(t, "shell")
		<-s.started
		cancel(first)
		polls := b.polls.Load()
		time.Sleep(1500 * time.Millisecond)
		if n := b.polls.Load() - polls; n > 5 {
			t.Errorf("%d polls in 1.5s while a handler stops", n)
		}
		second := b.enqueue(t, "shell")
		<-s.started
		cancel(second)
		other := b.enqueue(t, "fetch")
		waitFor(t, "the other command", func() bool { return b.state(t, other) == Succeeded })
		if b.acked(first.ID) || b.acked(second.ID) {
			t.Fatal("interrupt acknowledged while the handler runs")
		}
		close(s.release)
		waitFor(t, "the acknowledgements", func() bool { return b.acked(first.ID) && b.acked(second.ID) })
		if left, _ := b.store.interrupts(t.Context(), "e1"); len(left) != 0 {
			t.Fatalf("interrupts left: %+v", left)
		}
	})
}

// An interrupt for a command that the worker does not have is acknowledged
// at once.
func TestUnknownInterruptAcked(t *testing.T) {
	bothModes(t, func(t *testing.T, webSocket bool) {
		b, _ := startBench(t, &Worker{WebSocket: webSocket, Handler: newStubborn(t).handle})
		if err := b.store.putInterrupt(t.Context(), interrupt{Command: "x", Kind: "shell", Executor: "e1", Delivery: 1}); err != nil {
			t.Fatal(err)
		}
		b.hub.wake(t.Context(), "e1")
		waitFor(t, "the acknowledgement", func() bool { return b.acked("x") })
	})
}

// A command that the hub took away keeps its slot until its handler
// returned, and the interrupt received before is acknowledged through the
// session that is current by then.
func TestGoneJobKeepsItsSlot(t *testing.T) {
	bothModes(t, func(t *testing.T, webSocket bool) {
		s := newStubborn(t)
		b, _ := startBench(t, &Worker{WebSocket: webSocket, Handler: s.handle})
		c := b.enqueue(t, "shell")
		<-s.started
		if _, err := b.hub.Cancel(t.Context(), c.Kind, c.ID, "stop"); err != nil {
			t.Fatal(err)
		}
		<-s.canceled
		if _, err := b.hub.Open(t.Context(), "e1", Open{}); err != nil {
			t.Fatal(err)
		}
		<-b.sessions
		next := b.enqueue(t, "fetch")
		time.Sleep(300 * time.Millisecond)
		if st := b.state(t, next); st != Queued {
			t.Fatalf("next command %s while the only slot is in use", st)
		}
		// Opening the session dropped the interrupt. Put it back to see the
		// acknowledgement arrive.
		if err := b.store.putInterrupt(t.Context(), interrupt{Command: c.ID, Kind: c.Kind, Executor: "e1", Delivery: 1}); err != nil {
			t.Fatal(err)
		}
		if b.acked(c.ID) {
			t.Fatal("interrupt acknowledged while the handler runs")
		}
		close(s.release)
		waitFor(t, "the acknowledgement", func() bool { return b.acked(c.ID) })
		waitFor(t, "the next command", func() bool { return b.state(t, next) == Succeeded })
	})
}

// A handler that ignores its context does not hold up Run longer when its
// job is gone: Run does not wait DrainTimeout for a result first.
func TestGoneJobDoesNotDelayDrain(t *testing.T) {
	s := newStubborn(t) // never released
	b, stop := startBench(t, &Worker{Handler: s.handle, DrainTimeout: 2 * time.Second})
	b.enqueue(t, "shell")
	<-s.started
	if _, err := b.hub.Open(t.Context(), "e1", Open{}); err != nil {
		t.Fatal(err)
	}
	if cause := <-s.canceled; !errors.Is(cause, ErrStaleDelivery) {
		t.Fatalf("cause %v", cause)
	}
	start := time.Now()
	stop()
	if d := time.Since(start); d > 3500*time.Millisecond {
		t.Fatalf("Run returned after %v", d)
	}
}

// scriptLink answers calls with the given errors, then with success, and
// records the operations that succeeded.
type scriptLink struct {
	link
	mu   sync.Mutex
	errs []error
	done []string
}

func (l *scriptLink) call(_ context.Context, op string, in, _ any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		return err
	}
	if op == opInterruptAck {
		op += " " + in.(Ref).ID
	}
	l.done = append(l.done, op)
	return nil
}

func (l *scriptLink) calls() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.done)
}

func newScriptedRun(t *testing.T, w *Worker, l link) *run {
	r := &run{w: w, log: quiet, link: l, jobs: map[string]*jobState{}, handlers: map[string]int{},
		interrupts: map[string]Ref{}, changed: make(chan struct{})}
	r.jobsCtx, r.stopJobs = context.WithCancelCause(t.Context())
	t.Cleanup(func() { r.stopJobs(nil); r.wg.Wait() })
	return r
}

// A command delivered again while its old handler still runs uses two
// slots, and has stopped once both handlers returned.
func TestRedeliveryWhileHandlerRuns(t *testing.T) {
	release := map[int64]chan struct{}{1: make(chan struct{}), 2: make(chan struct{})}
	l := &scriptLink{}
	r := newScriptedRun(t, &Worker{Concurrency: 3, Handler: func(_ context.Context, job *Job) (any, error) {
		select {
		case <-release[job.Delivery]:
		case <-t.Context().Done(): // the test failed
		}
		return nil, nil
	}}, l)
	slots := func() int {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.busy()
	}
	for delivery := range int64(2) {
		if err := r.accept(t.Context(), l, wireCommand{Kind: "fetch", ID: "a", Delivery: delivery + 1}); err != nil {
			t.Fatal(err)
		}
	}
	if n := slots(); n != 2 {
		t.Fatalf("%d slots in use", n)
	}
	ref := Ref{Kind: "fetch", ID: "a", Delivery: 2}
	if stopped, known := r.interrupt(ref); stopped || known {
		t.Fatalf("stopped %v, known %v", stopped, known)
	}
	if stopped, known := r.interrupt(ref); stopped || !known {
		t.Fatalf("again: stopped %v, known %v", stopped, known)
	}
	close(release[2])
	waitFor(t, "the slot of the new handler", func() bool { return slots() == 1 })
	if got := l.calls(); !slices.Equal(got, []string{opAck, opAck}) {
		t.Fatalf("calls %q while the old handler runs", got)
	}
	close(release[1])
	waitFor(t, "the slot of the old handler", func() bool { return slots() == 0 })
	r.wg.Wait()
	if got := l.calls(); !slices.Equal(got, []string{opAck, opAck, opInterruptAck + " a", opResult}) {
		t.Fatalf("calls %q", got)
	}
	if stopped, _ := r.interrupt(ref); !stopped {
		t.Fatal("interrupt of a stopped command must be acknowledged at once")
	}
}

// The acknowledgement survives failed requests and the end of its session.
func TestAckInterruptRetries(t *testing.T) {
	old := &scriptLink{errs: []error{errLinkDown, errBoom, ErrStaleSession}}
	r := newScriptedRun(t, &Worker{Backoff: fastRetry}, old)
	r.interrupts["a"] = Ref{ID: "a"}
	done := make(chan struct{})
	go func() { defer close(done); r.ackInterrupt(Ref{ID: "a"}) }()
	waitFor(t, "the failures", func() bool { old.mu.Lock(); defer old.mu.Unlock(); return len(old.errs) == 0 })
	setLink := func(l link) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.link = l
		r.notify()
	}
	setLink(nil)
	next := &scriptLink{}
	setLink(next)
	<-done
	if got := next.calls(); !slices.Equal(got, []string{opInterruptAck + " a"}) || len(old.calls()) != 0 || len(r.interrupts) != 0 {
		t.Fatalf("calls %q, then %q; interrupts %v", old.calls(), got, r.interrupts)
	}
	// Without a session, it gives up when the worker abandons its jobs.
	setLink(nil)
	r.stopJobs(ErrInterrupted)
	r.ackInterrupt(Ref{ID: "a"})
	// A hub that rejects the request as malformed will not take it later.
	setLink(&scriptLink{errs: []error{ErrInvalid}})
	r.ackInterrupt(Ref{ID: "a"})
}
