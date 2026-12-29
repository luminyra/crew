package crew

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/tide"
	"github.com/luminyra/trans/ws"
)

var (
	errBoom = errors.New("boom")
	quiet   = slog.New(slog.DiscardHandler)
)

// faultStore fails the n-th call of one method. With cancel set, it
// cancels the context instead, so that the tide calls that follow fail.
type faultStore struct {
	*MemoryStore
	mu     sync.Mutex
	method string
	n      int
	calls  int
	fired  bool
	cancel context.CancelFunc
}

func (f *faultStore) fail(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if method != f.method {
		return nil
	}
	f.calls++
	if f.calls == f.n {
		f.fired = true
		if f.cancel != nil {
			f.cancel()
			return nil
		}
		return errBoom
	}
	return nil
}

func (f *faultStore) lockExecutor(ctx context.Context, id string, x bool) (executor, bool, error) {
	if err := f.fail("lockExecutor"); err != nil {
		return executor{}, false, err
	}
	if !x {
		if err := f.fail("lockExecutorShared"); err != nil {
			return executor{}, false, err
		}
	}
	return f.MemoryStore.lockExecutor(ctx, id, x)
}

func (f *faultStore) reserve(ctx context.Context, id string) error {
	if err := f.fail("reserve"); err != nil {
		return err
	}
	return f.MemoryStore.reserve(ctx, id)
}

func (f *faultStore) saveExecutor(ctx context.Context, e executor) error {
	if err := f.fail("saveExecutor"); err != nil {
		return err
	}
	return f.MemoryStore.saveExecutor(ctx, e)
}

func (f *faultStore) touch(ctx context.Context, id string, gen int64, seen time.Time) (bool, error) {
	if err := f.fail("touch"); err != nil {
		return false, err
	}
	return f.MemoryStore.touch(ctx, id, gen, seen)
}

func (f *faultStore) executors(ctx context.Context, after string, limit int) ([]executor, error) {
	if err := f.fail("executors"); err != nil {
		return nil, err
	}
	return f.MemoryStore.executors(ctx, after, limit)
}

func (f *faultStore) interrupts(ctx context.Context, e string) ([]interrupt, error) {
	if err := f.fail("interrupts"); err != nil {
		return nil, err
	}
	return f.MemoryStore.interrupts(ctx, e)
}

func (f *faultStore) putInterrupt(ctx context.Context, i interrupt) error {
	if err := f.fail("putInterrupt"); err != nil {
		return err
	}
	return f.MemoryStore.putInterrupt(ctx, i)
}

func (f *faultStore) deleteInterrupt(ctx context.Context, c string) error {
	if err := f.fail("deleteInterrupt"); err != nil {
		return err
	}
	return f.MemoryStore.deleteInterrupt(ctx, c)
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestHub(t testing.TB, store Store, observe func(context.Context, Event)) (*Hub, *tide.Engine, *testClock) {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)}
	engine, err := tide.New(tide.NewMemoryStore(), tide.Config{Now: clock.Now, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	h, err := New(Config{
		Engine: engine, Store: store, Now: clock.Now, Topic: "done", Observe: observe, Logger: quiet,
		Kinds: []Kind{{Name: "shell"}, {Name: "fetch", Idempotent: true, MaxAttempts: 1, Expiry: time.Minute}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return h, engine, clock
}

// script drives every operation once, ignoring errors.
func script(ctx context.Context, h *Hub, engine *tide.Engine, clock *testClock) {
	o, _ := h.Open(ctx, "e1", Open{Capabilities: []Capability{{Name: "x"}}})
	s := o.Session
	for i := range 4 {
		kind := "shell"
		if i%2 == 1 {
			kind = "fetch"
		}
		clock.advance(time.Millisecond)
		_, _ = h.Enqueue(ctx, Enqueue{Kind: kind, Payload: i})
	}
	b, _ := h.Poll(ctx, s, 3, 0)
	var refs []Ref
	for _, c := range b.Commands {
		refs = append(refs, Ref{Kind: c.Kind, ID: c.ID, Delivery: c.Delivery})
	}
	for len(refs) < 3 {
		refs = append(refs, Ref{Kind: "shell", ID: "missing", Delivery: 1})
	}
	_, _ = h.Ack(ctx, s, refs[0])
	_, _ = h.Ack(ctx, s, refs[2])
	_ = h.Progress(ctx, s, refs[0], jsontext.Value(`1`))
	_ = h.Progress(ctx, s, refs[1], jsontext.Value(`2`))
	_, _ = h.Finish(ctx, s, refs[0], Result{ID: "r", State: Succeeded})
	_, _ = h.Finish(ctx, s, refs[0], Result{ID: "r", State: Succeeded})
	_, _ = h.Heartbeat(ctx, s)
	clock.advance(40 * time.Second)
	_, _ = h.Heartbeat(ctx, s)
	_, _ = h.Cancel(ctx, refs[1].Kind, refs[1].ID, "stop")
	_, _ = h.Poll(ctx, s, 0, 0)
	_ = h.AckInterrupt(ctx, s, refs[1])
	_, _ = h.Finish(ctx, s, refs[1], Result{ID: "x", State: Failed})
	o2, _ := h.Open(ctx, "e1", Open{Resume: refs[2:]})
	_, _ = h.Poll(ctx, o2.Session, 2, 0)
	_ = h.DrainSession(ctx, o2.Session)
	_ = h.Drain(ctx, "e1")
	_ = h.Close(ctx, o2.Session, "stop")
	_, _ = h.Executors(ctx, "", 10)
	_, _ = h.Executor(ctx, "e1")
	o3, _ := h.Open(ctx, "e1", Open{})
	b3, _ := h.Poll(ctx, o3.Session, 5, 0)
	for _, c := range b3.Commands {
		r := Ref{Kind: c.Kind, ID: c.ID, Delivery: c.Delivery}
		_, _ = h.Ack(ctx, o3.Session, r)
	}
	clock.advance(2 * time.Minute)
	_, _ = engine.Sweep(ctx)
	_, _ = h.Open(ctx, "e1", Open{})
}

func TestStoreFaults(t *testing.T) {
	methods := []string{"lockExecutor", "reserve", "saveExecutor", "touch", "executors", "interrupts", "putInterrupt",
		"deleteInterrupt"}
	for _, cancel := range []bool{false, true} {
		for _, m := range methods {
			for n := 1; ; n++ {
				ctx, stop := context.WithCancel(t.Context())
				fs := &faultStore{MemoryStore: NewMemoryStore(), method: m, n: n}
				if cancel {
					fs.cancel = stop
				}
				h, engine, clock := newTestHub(t, fs, nil)
				script(ctx, h, engine, clock)
				stop()
				if !fs.fired {
					break
				}
			}
		}
	}
}

func TestObserve(t *testing.T) {
	var mu sync.Mutex
	seen := map[EventType]int{}
	h, engine, clock := newTestHub(t, NewMemoryStore(), func(ctx context.Context, e Event) {
		mu.Lock()
		seen[e.Type]++
		mu.Unlock()
		if e.Type == SessionClosed {
			panic("observer bug")
		}
	})
	script(t.Context(), h, engine, clock)
	for _, typ := range []EventType{SessionOpened, SessionFenced, SessionClosed, SessionDraining, CommandEnqueued,
		CommandDelivered, CommandAcked, CommandFinished, CommandReleased, CommandCanceled, RequestRejected} {
		if seen[typ] == 0 {
			t.Errorf("no %s event", typ)
		}
	}
}

func TestConfigErrors(t *testing.T) {
	engine, _ := tide.New(tide.NewMemoryStore(), tide.Config{})
	store := NewMemoryStore()
	k := []Kind{{Name: "a"}}
	for name, cfg := range map[string]Config{
		"no engine":        {Store: store, Kinds: k},
		"no store":         {Engine: engine, Kinds: k},
		"no kinds":         {Engine: engine, Store: store},
		"negative":         {Engine: engine, Store: store, Kinds: k, LeaseTTL: -1},
		"negative batch":   {Engine: engine, Store: store, Kinds: k, MaxBatch: -1},
		"wildcard group":   {Engine: engine, Store: store, Kinds: k, groups: map[string]string{"member": "*"}},
		"self group":       {Engine: engine, Store: store, Kinds: k, groups: map[string]string{"member": "member"}},
		"unnamed kind":     {Engine: engine, Store: store, Kinds: []Kind{{}}},
		"negative attempt": {Engine: engine, Store: store, Kinds: []Kind{{Name: "a", MaxAttempts: -1}}},
		"negative expiry":  {Engine: engine, Store: store, Kinds: []Kind{{Name: "a", Expiry: -1}}},
		"bad requirement":  {Engine: engine, Store: store, Kinds: []Kind{{Name: "a", Requires: []Requirement{{}}}}},
		"twice":            {Engine: engine, Store: store, Kinds: []Kind{{Name: "a"}, {Name: "a"}}},
	} {
		if _, err := New(cfg); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := New(Config{Engine: engine, Store: store, Kinds: k}); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Engine: engine, Store: store, Kinds: k}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("kind registered twice on the engine: %v", err)
	}
}

func TestArgumentErrors(t *testing.T) {
	ctx := t.Context()
	h, _, _ := newTestHub(t, NewMemoryStore(), nil)
	o, _ := h.Open(ctx, "e1", Open{})
	s := o.Session
	checks := map[string]error{}
	_, checks["enqueue kind"] = h.Enqueue(ctx, Enqueue{Kind: "nope"})
	_, checks["enqueue payload"] = h.Enqueue(ctx, Enqueue{Kind: "shell", Payload: []byte("{")})
	_, checks["enqueue func"] = h.Enqueue(ctx, Enqueue{Kind: "shell", Payload: func() {}})
	_, checks["enqueue requirement"] = h.Enqueue(ctx, Enqueue{Kind: "shell", Requires: []Requirement{{}}})
	_, checks["get kind"] = h.Get(ctx, "nope", "x")
	_, checks["bykey kind"] = h.ByKey(ctx, "nope", "x")
	_, checks["list kind"] = h.List(ctx, "nope", Query{})
	_, checks["list limit"] = h.List(ctx, "shell", Query{Limit: -1})
	_, checks["cancel kind"] = h.Cancel(ctx, "nope", "x", "")
	_, checks["resolve kind"] = h.Resolve(ctx, "nope", "x", Resolution{State: Failed})
	_, checks["resolve state"] = h.Resolve(ctx, "shell", "x", Resolution{State: Running})
	_, checks["resolve output"] = h.Resolve(ctx, "shell", "x", Resolution{State: Succeeded, Output: func() {}})
	_, checks["executors limit"] = h.Executors(ctx, "", 5000)
	_, checks["open id"] = h.Open(ctx, "", Open{})
	_, checks["open info"] = h.Open(ctx, "e", Open{Info: jsontext.Value("{")})
	_, checks["poll max"] = h.Poll(ctx, s, -1, 0)
	checks["progress json"] = h.Progress(ctx, s, Ref{Kind: "shell", ID: "x"}, jsontext.Value("{"))
	_, checks["finish output"] = h.Finish(ctx, s, Ref{Kind: "shell", ID: "x"}, Result{ID: "r", State: Succeeded, Output: jsontext.Value("{")})
	_, checks["finish kind"] = h.Finish(ctx, s, Ref{Kind: "nope", ID: "x"}, Result{ID: "r", State: Succeeded})
	_, checks["ack kind"] = h.Ack(ctx, s, Ref{Kind: "nope", ID: "x"})
	for name, err := range checks {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := h.Get(ctx, "shell", "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("get missing: %v", err)
	}
	if _, err := h.ByKey(ctx, "shell", "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("by key missing: %v", err)
	}
	if _, err := h.Cancel(ctx, "shell", "missing", ""); !errors.Is(err, ErrNotFound) {
		t.Errorf("cancel missing: %v", err)
	}
	c, err := h.Enqueue(ctx, Enqueue{Kind: "shell", Payload: jsontext.Value(`{"a":1}`)})
	if err != nil || string(c.Payload) != `{"a":1}` {
		t.Fatalf("raw payload: %+v %v", c, err)
	}
	c, err = h.Enqueue(ctx, Enqueue{Kind: "shell", Payload: []byte(`[1]`)})
	if err != nil || string(c.Payload) != `[1]` {
		t.Fatalf("byte payload: %+v %v", c, err)
	}
	ctx2, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := h.Poll(ctx2, s, 1, time.Second); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled poll: %v", err)
	}
	ctx3, cancel3 := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel3()
	h.cfg.Now = time.Now
	if _, err := h.Poll(ctx3, s, 0, time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("poll past deadline: %v", err)
	}
}

func TestVersions(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want int
	}{
		{"1.10.0", "1.9", 1}, {"v1.2", "1.2.0", 0}, {"1.2.0-beta", "1.2", 0}, {"", "0", 0},
		{"1.2.a", "1.2.b", -1}, {"2", "10", -1}, {"1..2", "1.0.2", 0},
	} {
		if got := CompareVersions(tc.a, tc.b); got != tc.want {
			t.Errorf("CompareVersions(%q, %q) = %d", tc.a, tc.b, got)
		}
	}
	if !(Requirement{Name: "a"}).MetBy([]Capability{{Name: "a"}}) || (Requirement{Name: "a", MinVersion: "2"}).MetBy([]Capability{{Name: "a", Version: "1"}}) {
		t.Fatal("MetBy")
	}
	for _, st := range []State{Succeeded, Failed, Canceled, Expired} {
		if !st.Final() {
			t.Errorf("%s not final", st)
		}
	}
	if Running.Final() || Unknown.Final() {
		t.Error("running or unknown final")
	}
}

func TestErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want error
	}{
		{fromTide(tide.ErrNotFound, "", "x", 0), ErrNotFound},
		{fromTide(tide.ErrFinished, Canceled, "x", 0), ErrFinished},
		{fromTide(tide.ErrStaleLease, "", "x", 0), ErrStaleDelivery},
		{fromTide(tide.ErrInvalid, "", "x", 0), ErrInvalid},
		{fromTide(errBoom, "", "x", 0), errBoom},
	} {
		if !errors.Is(tc.err, tc.want) {
			t.Errorf("%v is not %v", tc.err, tc.want)
		}
	}
	if fromTide(nil, "", "", 0) != nil {
		t.Error("nil")
	}
	if st, ok := FinishedState(fromTide(tide.ErrFinished, Canceled, "x", 0)); !ok || st != Canceled {
		t.Error("finished state")
	}
	if _, ok := FinishedState(errBoom); ok {
		t.Error("finished state of boom")
	}
	for _, code := range []string{CodeStaleSession, CodeStaleDelivery, CodeFinished, CodeNotFound, CodeInvalid, CodeUnauthenticated, "other"} {
		err := errFromWire(409, wireError{Code: code, Message: "m", State: Canceled})
		if status, ok := err.(interface{ HTTPStatus() int }); ok && status.HTTPStatus() != 409 {
			t.Errorf("status of %s", code)
		}
		status, back := wireErr(err)
		if code != "other" && back.Code != code {
			t.Errorf("round trip of %s: %d %+v", code, status, back)
		}
		if err.Error() == "" {
			t.Error("empty message")
		}
	}
	var e error = &Error{Code: "c"}
	if e.Error() != "c" || (&Error{Code: "c", Message: "m"}).Error() != "c: m" {
		t.Error("Error.Error")
	}
	if got := errorOf(errs.New("x", errs.Code.Attr("X_CODE"))); got.Code != "X_CODE" {
		t.Errorf("errorOf %+v", got)
	}
}

func TestSQLHelpers(t *testing.T) {
	if (&SQLStore{postgres: true}).boolArg(true) != true {
		t.Fatal("postgres args")
	}
	lite := &SQLStore{}
	if lite.boolArg(true) != 1 || lite.boolArg(false) != 0 {
		t.Fatal("sqlite args")
	}
	if _, err := jsonArg(func() {}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if v, _ := jsonArg(nil); v != nil {
		t.Fatal("nil json")
	}
	if rawArg(nil) != nil {
		t.Fatal("nil raw")
	}
	if compact([]byte("not json")) == nil {
		t.Fatal("compact keeps invalid JSON")
	}
}

func TestMemoryStoreTx(t *testing.T) {
	m := NewMemoryStore()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := m.tx(ctx, func(context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if ok, _ := m.touch(t.Context(), "nobody", 1, time.Now()); ok {
		t.Fatal("touched nobody")
	}
}

func TestDialWSRefused(t *testing.T) {
	ctx := t.Context()
	h, _, _ := newTestHub(t, NewMemoryStore(), nil)
	o, _ := h.Open(ctx, "e1", Open{})
	srv := httptest.NewServer(h.Handler(HandlerConfig{Identify: func(*http.Request) (string, error) { return "e1", nil }}))
	defer srv.Close()
	if _, err := h.Open(ctx, "e1", Open{}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{URL: srv.URL, Dialer: &ws.Dialer{Header: http.Header{"X-Extra": {"1"}}}}
	if _, err := dialWS(ctx, w, o.Session.Generation); !errors.Is(err, ErrStaleSession) {
		t.Fatalf("stale dial: %v", err)
	}
	if _, err := dialWS(ctx, &Worker{URL: "http://127.0.0.1:1"}, 1); !errors.Is(err, errLinkDown) {
		t.Fatalf("unreachable: %v", err)
	}
	if _, err := dialWS(ctx, &Worker{URL: "https://127.0.0.1:1"}, 1); !errors.Is(err, errLinkDown) {
		t.Fatalf("unreachable tls: %v", err)
	}
	l, err := dialWS(ctx, &Worker{URL: srv.URL}, 2)
	if err != nil {
		t.Fatal(err)
	}
	l.fail(errBoom)
	<-l.done
	if err := l.call(ctx, opHeartbeat, struct{}{}, nil); !errors.Is(err, errBoom) {
		t.Fatalf("call after failure: %v", err)
	}
	if err := l.send(wsIn{Op: "pull"}); err == nil {
		t.Fatal("send after failure")
	}
	for ok := true; ok; { // batches the hub pushed before the failure
		_, ok = l.take()
	}
	if _, err := l.poll(ctx, 0, time.Second); err == nil {
		t.Fatal("poll after failure")
	}
	if err := l.call(ctx, opHeartbeat, func() {}, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad body: %v", err)
	}
	hl := &httpLink{w: &Worker{URL: "http://127.0.0.1:1"}, gen: 1}
	if err := hl.call(ctx, opHeartbeat, func() {}, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad http body: %v", err)
	}
	if err := (&httpLink{w: &Worker{URL: "::"}}).call(ctx, opHeartbeat, struct{}{}, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad url: %v", err)
	}
}

func TestWSLinkCalls(t *testing.T) {
	ctx := t.Context()
	h, _, _ := newTestHub(t, NewMemoryStore(), nil)
	h.cfg.Now = time.Now
	o, _ := h.Open(ctx, "e1", Open{})
	srv := httptest.NewServer(h.Handler(HandlerConfig{Identify: func(*http.Request) (string, error) { return "e1", nil }}))
	defer srv.Close()
	l, err := dialWS(ctx, &Worker{URL: srv.URL + "/"}, o.Session.Generation)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	var st wireStatus
	if err := l.call(ctx, opHeartbeat, struct{}{}, &st); err != nil {
		t.Fatal(err)
	}
	if err := l.call(ctx, opAck, Ref{Kind: "shell", ID: "missing", Delivery: 1}, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ack missing: %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := l.call(cctx, opHeartbeat, struct{}{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled call: %v", err)
	}
	if b, err := l.poll(ctx, 0, 20*time.Millisecond); err != nil || len(b.Commands) != 0 {
		t.Fatalf("first poll: %+v %v", b, err)
	}
	if b, err := l.poll(ctx, 0, 20*time.Millisecond); err != nil || len(b.Commands) != 0 {
		t.Fatalf("idle poll: %+v %v", b, err)
	}
	if _, err := l.poll(cctx, 0, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled poll: %v", err)
	}
}

func TestHandlerInternalError(t *testing.T) {
	fs := &faultStore{MemoryStore: NewMemoryStore(), method: "lockExecutor", n: 1}
	h, _, _ := newTestHub(t, fs, nil)
	srv := httptest.NewServer(h.Handler(HandlerConfig{Identify: func(*http.Request) (string, error) { return "e1", nil }}))
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/v1/sessions", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 500 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	fs.method, fs.calls = "lockExecutor", 0
	req, _ := http.NewRequest("GET", srv.URL+"/v1/connect", nil)
	req.Header.Set(HeaderGeneration, "1")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 500 {
		t.Fatalf("connect status %d", resp.StatusCode)
	}
}

// A worker whose hub keeps failing retries, and its jobs' results wait
// for the next session.
func TestWorkerRetriesFailures(t *testing.T) {
	fs := &faultStore{MemoryStore: NewMemoryStore()}
	h, _, _ := newTestHub(t, fs, nil)
	h.cfg.Now = time.Now
	h.cfg.MaxPollWait = 50 * time.Millisecond
	srv := httptest.NewServer(h.Handler(HandlerConfig{Identify: func(*http.Request) (string, error) { return "e1", nil }}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{})
	finish := make(chan struct{})
	w := &Worker{URL: srv.URL, Logger: quiet, Backoff: fastRetry, Handler: func(ctx context.Context, job *Job) (any, error) {
		close(started)
		<-finish
		_ = job.Progress(ctx, 1)
		return "ok", nil
	}}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	c, _ := h.Enqueue(t.Context(), Enqueue{Kind: "fetch"})
	<-started
	// Fail the next result once: the worker retries it.
	fs.mu.Lock()
	fs.method, fs.n, fs.calls = "lockExecutorShared", 2, 0
	fs.mu.Unlock()
	close(finish)
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, _ := h.Get(t.Context(), "fetch", c.ID)
		if got.State == Succeeded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("command %+v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

var fastRetry = resilRetry()

func resilRetry() resil.Retry {
	return resil.Retry{Delay: 5 * time.Millisecond, MaxDelay: 20 * time.Millisecond}
}

func TestLateResultObserved(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	var finished []Event
	h, engine, clock := newTestHub(t, NewMemoryStore(), func(_ context.Context, e Event) {
		if e.Type == CommandFinished {
			mu.Lock()
			finished = append(finished, e)
			mu.Unlock()
		}
	})
	c, err := h.Enqueue(ctx, Enqueue{Kind: "shell"})
	if err != nil {
		t.Fatal(err)
	}
	o, _ := h.Open(ctx, "e1", Open{})
	b, err := h.Poll(ctx, o.Session, 1, 0)
	if err != nil || len(b.Commands) != 1 {
		t.Fatalf("poll %+v, %v", b, err)
	}
	r := Ref{Kind: "shell", ID: c.ID, Delivery: b.Commands[0].Delivery}
	if _, err := h.Ack(ctx, o.Session, r); err != nil {
		t.Fatal(err)
	}
	clock.advance(2 * time.Minute)
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := h.Get(ctx, "shell", c.ID); got.State != Unknown {
		t.Fatalf("state %s", got.State)
	}
	o, _ = h.Open(ctx, "e1", Open{})
	if _, err := h.Finish(ctx, o.Session, r, Result{ID: "late", State: Succeeded}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(finished) != 1 || finished[0].Command != c.ID || finished[0].State != Succeeded {
		t.Fatalf("finished events %+v", finished)
	}
}

// TestCodeStatus checks that errors arriving over a WebSocket carry the
// status the HTTP API would have answered.
func TestCodeStatus(t *testing.T) {
	for _, err := range []error{ErrStaleSession, ErrStaleDelivery, ErrFinished, ErrNotFound, ErrInvalid,
		ErrUnauthenticated, errors.New("boom")} {
		status, body := wireErr(err)
		if got := codeStatus(body.Code); got != status {
			t.Errorf("%s: status %d, want %d", body.Code, got, status)
		}
		if re, ok := errors.AsType[*remoteError](errFromWire(codeStatus(body.Code), body)); !ok || re.HTTPStatus() != status {
			t.Errorf("%s: remote error %v", body.Code, re)
		}
	}
}

func TestRunningLeaseRenewalAndRedelivery(t *testing.T) {
	h, _, clock := newTestHub(t, NewMemoryStore(), nil)
	h.cfg.AckTimeout = 2 * h.cfg.LeaseTTL
	ctx := t.Context()
	o, err := h.Open(ctx, "worker", Open{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := h.Enqueue(ctx, Enqueue{Kind: "shell", Payload: i}); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := h.Poll(ctx, o.Session, 2, 0)
	if err != nil || len(batch.Commands) != 2 {
		t.Fatalf("initial poll: %+v, %v", batch, err)
	}
	running, pending := batch.Commands[0], batch.Commands[1]
	if _, err := h.Ack(ctx, o.Session, Ref{Kind: running.Kind, ID: running.ID, Delivery: running.Delivery}); err != nil {
		t.Fatal(err)
	}
	checkExpiry := func(a Assignment, want time.Time) {
		t.Helper()
		p, err := h.kinds[a.Kind].t.Get(ctx, a.ID)
		if err != nil || !p.Lease.Expires.Equal(want) {
			t.Fatalf("%s expiry: got %v, %v, want %v", a.ID, p.Lease.Expires, err, want)
		}
	}
	start := clock.Now()
	clock.advance(h.cfg.LeaseTTL/2 - time.Microsecond)
	if _, err := h.Heartbeat(ctx, o.Session); err != nil {
		t.Fatal(err)
	}
	checkExpiry(running, start.Add(h.cfg.LeaseTTL))
	clock.advance(time.Microsecond)
	batch, err = h.Poll(ctx, o.Session, 0, 0)
	if err != nil || len(batch.Commands) != 1 || batch.Commands[0].ID != pending.ID || batch.Commands[0].Delivery != pending.Delivery {
		t.Fatalf("redelivery: %+v, %v", batch, err)
	}
	checkExpiry(running, clock.Now().Add(h.cfg.LeaseTTL))
	clock.advance(h.cfg.LeaseTTL / 2)
	if _, err := h.Heartbeat(ctx, o.Session); err != nil {
		t.Fatal(err)
	}
	checkExpiry(running, clock.Now().Add(h.cfg.LeaseTTL))
	checkExpiry(pending, start.Add(h.cfg.AckTimeout))
}

func TestCloseClearsOnlySessionExecutorCursors(t *testing.T) {
	h, _, _ := newTestHub(t, NewMemoryStore(), nil)
	ctx := t.Context()
	o, err := h.Open(ctx, "worker", Open{})
	if err != nil {
		t.Fatal(err)
	}
	h.setCursor("worker", "shell", "first")
	h.setCursor("other", "shell", "second")
	if err := h.Close(ctx, o.Session, "done"); err != nil {
		t.Fatal(err)
	}
	if h.cursor("worker", "shell") != "" || h.cursor("other", "shell") != "second" {
		t.Fatal("closing a session must clear only its executor's cursors")
	}
}

func TestHeartbeatCanceledAfterTouch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := &faultStore{MemoryStore: NewMemoryStore(), method: "touch", n: 1, cancel: cancel}
	h, _, _ := newTestHub(t, store, nil)
	o, err := h.Open(ctx, "worker", Open{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Heartbeat(ctx, o.Session); !errors.Is(err, context.Canceled) {
		t.Fatalf("heartbeat during canceled lease scan: %v", err)
	}
}
