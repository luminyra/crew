// Package crewtest checks that a pair of stores, a tide store and a crew
// store on the same database, gives crew's guarantees: fencing, no loss
// after a crash, idempotent acknowledgements and results, interrupts that
// never reopen a command, expiry, draining, capability routing and
// restarts. crew runs it on its memory stores, and on SQLite and
// PostgreSQL in its integration module.
package crewtest

import (
	"encoding/json/jsontext"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
)

// Harness opens stores for the suite.
type Harness struct {
	// Stores returns a tide store and a crew store on one fresh, empty
	// database.
	Stores func(t *testing.T) (tide.Store, crew.Store)
	// Reopen returns new stores on the same database, as after a restart.
	Reopen func(t *testing.T, ts tide.Store, cs crew.Store) (tide.Store, crew.Store)
	// Staged, when set, returns the messages committed transitions staged,
	// so the suite can check notices.
	Staged func(t *testing.T, ts tide.Store) []dove.Message
}

// Clock is a manual clock.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a clock at a fixed time.
func NewClock() *Clock {
	return &Clock{now: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)}
}

// Now returns the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Kinds used by the suite.
var (
	// Shell is not idempotent and needs the "shell" capability.
	Shell = crew.Kind{Name: "shell", Requires: []crew.Requirement{{Name: "shell"}}}
	// Fetch is idempotent with two attempts, and expires after a minute.
	Fetch = crew.Kind{Name: "fetch", Idempotent: true, MaxAttempts: 2, Expiry: time.Minute}
)

// Fixture is a hub on the harness's stores.
type Fixture struct {
	T      *testing.T
	Clock  *Clock
	Engine *tide.Engine
	Hub    *crew.Hub
	TS     tide.Store
	CS     crew.Store
	h      Harness
}

// Topic is the notice topic of fixtures whose harness has Staged.
const Topic = "crew.done"

// New returns a fixture on fresh stores.
func New(t *testing.T, h Harness) *Fixture {
	t.Helper()
	ts, cs := h.Stores(t)
	f := &Fixture{T: t, Clock: NewClock(), h: h}
	f.open(ts, cs)
	return f
}

func (f *Fixture) open(ts tide.Store, cs crew.Store) {
	f.T.Helper()
	engine, err := tide.New(ts, tide.Config{Now: f.Clock.Now})
	if err != nil {
		f.T.Fatal(err)
	}
	cfg := crew.Config{
		Engine: engine, Store: cs, Kinds: []crew.Kind{Shell, Fetch}, Now: f.Clock.Now,
		AckTimeout: 10 * time.Second, LeaseTTL: 30 * time.Second, HeartbeatTimeout: 20 * time.Second,
	}
	if f.h.Staged != nil {
		cfg.Topic = Topic
	}
	cfg.SetExecutorGroup("member-a", "group")
	cfg.SetExecutorGroup("member-b", "group")
	hub, err := crew.New(cfg)
	if err != nil {
		f.T.Fatal(err)
	}
	f.Engine, f.Hub, f.TS, f.CS = engine, hub, ts, cs
}

// Restart replaces the engine and hub with new ones on reopened stores.
func (f *Fixture) Restart() {
	f.T.Helper()
	ts, cs := f.h.Reopen(f.T, f.TS, f.CS)
	f.open(ts, cs)
}

// Sweep advances the clock and sweeps.
func (f *Fixture) Sweep(d time.Duration) {
	f.T.Helper()
	f.Clock.Advance(d)
	if _, err := f.Engine.Sweep(f.T.Context()); err != nil {
		f.T.Fatal(err)
	}
}

// Open opens a session with the shell capability.
func (f *Fixture) Open(executor string, resume ...crew.Ref) crew.Opened {
	f.T.Helper()
	o, err := f.Hub.Open(f.T.Context(), executor, crew.Open{
		Capabilities: []crew.Capability{{Name: "shell", Version: "1.2.0"}}, Info: jsontext.Value(`{"v":"1"}`), Resume: resume,
	})
	if err != nil {
		f.T.Fatal(err)
	}
	return o
}

// Enqueue enqueues a command.
func (f *Fixture) Enqueue(e crew.Enqueue) crew.Command {
	f.T.Helper()
	f.Clock.Advance(time.Millisecond) // IDs order commands by time
	c, err := f.Hub.Enqueue(f.T.Context(), e)
	if err != nil {
		f.T.Fatal(err)
	}
	return c
}

// Poll polls without waiting.
func (f *Fixture) Poll(s crew.Session, max int) crew.Batch {
	f.T.Helper()
	b, err := f.Hub.Poll(f.T.Context(), s, max, 0)
	if err != nil {
		f.T.Fatal(err)
	}
	return b
}

// Take polls for one command and acknowledges it.
func (f *Fixture) Take(s crew.Session) crew.Ref {
	f.T.Helper()
	b := f.Poll(s, 1)
	if len(b.Commands) != 1 {
		f.T.Fatalf("got %d commands, want 1", len(b.Commands))
	}
	r := ref(b.Commands[0])
	if _, err := f.Hub.Ack(f.T.Context(), s, r); err != nil {
		f.T.Fatal(err)
	}
	return r
}

// State returns a command's state.
func (f *Fixture) State(r crew.Ref) crew.State {
	f.T.Helper()
	c, err := f.Hub.Get(f.T.Context(), r.Kind, r.ID)
	if err != nil {
		f.T.Fatal(err)
	}
	return c.State
}

func ref(a crew.Assignment) crew.Ref { return crew.Ref{Kind: a.Kind, ID: a.ID, Delivery: a.Delivery} }

func ok(r crew.Ref, id string) crew.Result {
	return crew.Result{ID: id, State: crew.Succeeded, Output: jsontext.Value(`{"ok":true}`)}
}

func want(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error %v, want %v", err, target)
	}
}

func wantState(t *testing.T, got, want crew.State) {
	t.Helper()
	if got != want {
		t.Fatalf("state %s, want %s", got, want)
	}
}

// Run runs the suite.
func Run(t *testing.T, h Harness) {
	tests := map[string]func(t *testing.T, f *Fixture){
		"Lifecycle":            lifecycle,
		"TakeoverFences":       takeoverFences,
		"TakeoverRequeues":     takeoverRequeues,
		"Resume":               resume,
		"CrashAfterTake":       crashAfterTake,
		"LeaseExpiry":          leaseExpiry,
		"LateResultSettles":    lateResultSettles,
		"Duplicates":           duplicates,
		"InterruptNoReopen":    interruptNoReopen,
		"Expiry":               expiry,
		"Draining":             draining,
		"CapabilityRouting":    capabilityRouting,
		"ExecutorGroup":        executorGroup,
		"Restart":              restart,
		"CloseReleases":        closeReleases,
		"ResolveUnknown":       resolveUnknown,
		"ExecutorsAndPresence": executorsAndPresence,
		"ExpiryKept":           expiryKept,
		"LateAck":              lateAck,
		"KindsTakeTurns":       kindsTakeTurns,
		"UnmetVersionsSkipped": unmetVersionsSkipped,
	}
	for name, fn := range tests {
		t.Run(name, func(t *testing.T) {
			if name == "Restart" && h.Reopen == nil {
				t.Skip("no Reopen")
			}
			fn(t, New(t, h))
		})
	}
}

func executorGroup(t *testing.T, f *Fixture) {
	ctx := t.Context()
	a, b := f.Open("member-a").Session, f.Open("member-b").Session
	other := f.Open("member-c").Session // identical capabilities, not a member
	one := f.Enqueue(crew.Enqueue{Kind: "shell", Executor: "group"})
	two := f.Enqueue(crew.Enqueue{Kind: "shell", Executor: "group"})
	f.Enqueue(crew.Enqueue{Kind: "shell", Executor: "group", Requires: []crew.Requirement{{Name: "extra"}}})
	if batch := f.Poll(other, 3); len(batch.Commands) != 0 {
		t.Fatal("group command leaked to an outsider")
	}
	lost := ref(f.Poll(a, 1).Commands[0])
	running := f.Take(b)
	if lost.ID != one.ID || running.ID != two.ID || len(f.Poll(b, 3).Commands) != 0 {
		t.Fatal("group delivery ignored a lease or capability")
	}
	f.Sweep(11 * time.Second)
	retry := f.Take(b)
	if retry.ID != lost.ID || retry.Delivery <= lost.Delivery {
		t.Fatalf("redelivery %+v", retry)
	}
	_, err := f.Hub.Ack(ctx, a, lost)
	want(t, err, crew.ErrStaleDelivery)
	_, err = f.Hub.Finish(ctx, a, retry, ok(retry, "wrong-member"))
	want(t, err, crew.ErrStaleDelivery)
	_, err = f.Hub.Cancel(ctx, retry.Kind, retry.ID, "stop")
	want(t, err, nil)
	if len(f.Poll(a, 1).Interrupts) != 0 || len(f.Poll(b, 1).Interrupts) != 1 {
		t.Fatal("interrupt did not reach the current holder exclusively")
	}
	f.Sweep(31 * time.Second)
	wantState(t, f.State(running), crew.Unknown)
	if len(f.Poll(a, 1).Commands) != 0 {
		t.Fatal("replayed acknowledged non-idempotent command")
	}
}

func lifecycle(t *testing.T, f *Fixture) {
	ctx := t.Context()
	c := f.Enqueue(crew.Enqueue{Kind: "shell", Key: "k1", Payload: map[string]string{"cmd": "ls"}})
	wantState(t, c.State, crew.Queued)
	if _, err := f.Hub.Enqueue(ctx, crew.Enqueue{Kind: "shell", Key: "k1"}); !errors.Is(err, crew.ErrDuplicate) {
		t.Fatalf("duplicate enqueue: %v", err)
	}
	s := f.Open("e1").Session
	if s.Generation != 1 {
		t.Fatalf("generation %d", s.Generation)
	}
	b := f.Poll(s, 4)
	if len(b.Commands) != 1 || b.Commands[0].ID != c.ID || b.Commands[0].Delivery != 1 || b.Commands[0].Attempt != 1 {
		t.Fatalf("batch %+v", b)
	}
	if string(b.Commands[0].Payload) != `{"cmd":"ls"}` {
		t.Fatalf("payload %s", b.Commands[0].Payload)
	}
	// An unacknowledged delivery repeats, in case the response was lost.
	if again := f.Poll(s, 4); len(again.Commands) != 1 || again.Commands[0].Delivery != 1 {
		t.Fatalf("repeat %+v", again)
	}
	r := ref(b.Commands[0])
	if err := f.Hub.Progress(ctx, s, r, jsontext.Value(`{"pct":50}`)); err != nil {
		t.Fatal(err)
	}
	wantState(t, f.State(r), crew.Running)
	if dup, err := f.Hub.Finish(ctx, s, r, ok(r, "res-1")); err != nil || dup {
		t.Fatalf("finish: %v %v", dup, err)
	}
	got, _ := f.Hub.Get(ctx, "shell", c.ID)
	if got.State != crew.Succeeded || string(got.Output) != `{"ok":true}` || string(got.Progress) != `{"pct":50}` ||
		got.Attempts != 1 || got.Holder != "e1" || !got.Finished() {
		t.Fatalf("command %+v", got)
	}
	if byKey, err := f.Hub.ByKey(ctx, "shell", "k1"); err != nil || byKey.ID != c.ID {
		t.Fatalf("by key: %v", err)
	}
	if f.h.Staged != nil {
		msgs := f.h.Staged(t, f.TS)
		if len(msgs) != 1 || msgs[0].Topic != Topic || msgs[0].Key != c.ID {
			t.Fatalf("staged %+v", msgs)
		}
	}
}

func takeoverFences(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	old := f.Open("e1").Session
	r := f.Take(old)
	opened := f.Open("e1")
	if opened.Fenced != old.Generation || opened.Session.Generation != old.Generation+1 {
		t.Fatalf("opened %+v", opened)
	}
	// The old process's late result loses, and the command that is not
	// idempotent is now unknown.
	_, err := f.Hub.Finish(ctx, old, r, ok(r, "late"))
	want(t, err, crew.ErrStaleSession)
	_, err = f.Hub.Poll(ctx, old, 1, 0)
	want(t, err, crew.ErrStaleSession)
	_, err = f.Hub.Ack(ctx, old, r)
	want(t, err, crew.ErrStaleSession)
	_, err = f.Hub.Heartbeat(ctx, old)
	want(t, err, crew.ErrStaleSession)
	wantState(t, f.State(r), crew.Unknown)
	// The new session gets nothing to run again.
	if b := f.Poll(opened.Session, 4); len(b.Commands) != 0 {
		t.Fatalf("redelivered %+v", b)
	}
	// A result under the new session for the old delivery is stale too.
	_, err = f.Hub.Finish(ctx, opened.Session, crew.Ref{Kind: r.Kind, ID: r.ID, Delivery: r.Delivery + 1}, ok(r, "x"))
	want(t, err, crew.ErrStaleDelivery)
}

func takeoverRequeues(t *testing.T, f *Fixture) {
	ctx := t.Context()
	c := f.Enqueue(crew.Enqueue{Kind: "fetch", Executor: "e1"})
	old := f.Open("e1").Session
	r := f.Take(old)
	s := f.Open("e1").Session
	r2 := f.Take(s)
	if r2.ID != c.ID || r2.Delivery != r.Delivery+1 {
		t.Fatalf("redelivery %+v after %+v", r2, r)
	}
	_, err := f.Hub.Finish(ctx, old, r, ok(r, "old"))
	want(t, err, crew.ErrStaleSession)
	// The second execution is the last: losing it fails the command.
	s3 := f.Open("e1").Session
	wantState(t, f.State(r2), crew.Failed)
	got, _ := f.Hub.Get(ctx, "fetch", c.ID)
	if got.Reason != "attempts exhausted" || got.Attempts != 2 {
		t.Fatalf("command %+v", got)
	}
	if b := f.Poll(s3, 4); len(b.Commands) != 0 {
		t.Fatalf("batch %+v", b)
	}
}

func resume(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	old := f.Open("e1").Session
	a := f.Take(old)
	b := f.Take(old)
	if _, err := f.Hub.Cancel(ctx, b.Kind, b.ID, "user"); err != nil {
		t.Fatal(err)
	}
	stale := crew.Ref{Kind: "shell", ID: "missing", Delivery: 1}
	opened := f.Open("e1", a, b, stale)
	if len(opened.Resumed) != 1 || opened.Resumed[0] != a || len(opened.Gone) != 2 {
		t.Fatalf("opened %+v", opened)
	}
	// The resumed command finishes under the new session.
	if _, err := f.Hub.Finish(ctx, opened.Session, a, ok(a, "r")); err != nil {
		t.Fatal(err)
	}
	wantState(t, f.State(a), crew.Succeeded)
	// The interrupt of the canceled command was dropped with the old
	// session: the new one never ran it.
	if bt := f.Poll(opened.Session, 0); len(bt.Interrupts) != 0 {
		t.Fatalf("interrupts %+v", bt.Interrupts)
	}
}

func crashAfterTake(t *testing.T, f *Fixture) {
	ctx := t.Context()
	c := f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	b := f.Poll(s, 1) // delivered, then the executor crashes before acking
	r := ref(b.Commands[0])
	f.Sweep(11 * time.Second) // past the ack timeout
	wantState(t, f.State(r), crew.Queued)
	s2 := f.Open("e2").Session
	r2 := f.Take(s2)
	if r2.ID != c.ID || r2.Delivery != 2 {
		t.Fatalf("redelivery %+v", r2)
	}
	// The first session still lives but its delivery is stale.
	_, err := f.Hub.Ack(ctx, s, r)
	want(t, err, crew.ErrStaleDelivery)
	_, err = f.Hub.Finish(ctx, s, r, ok(r, "x"))
	want(t, err, crew.ErrStaleDelivery)
	if _, err := f.Hub.Finish(ctx, s2, r2, ok(r2, "y")); err != nil {
		t.Fatal(err)
	}
	got, _ := f.Hub.Get(ctx, "shell", c.ID)
	if got.Attempts != 1 || got.Delivery != 2 || got.Holder != "e2" {
		t.Fatalf("command %+v", got)
	}
}

func leaseExpiry(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "fetch"})
	s := f.Open("e1").Session
	r := f.Take(s)
	// Polls renew the lease.
	f.Sweep(20 * time.Second)
	f.Poll(s, 0)
	f.Sweep(20 * time.Second)
	wantState(t, f.State(r), crew.Running)
	// Silence lets it lapse: the idempotent command is retried.
	f.Sweep(31 * time.Second)
	wantState(t, f.State(r), crew.Queued)
	s2 := f.Open("e2").Session
	r2 := f.Take(s2)
	_, err := f.Hub.Finish(ctx, s, r, ok(r, "late"))
	want(t, err, crew.ErrStaleDelivery)
	f.Sweep(31 * time.Second)
	wantState(t, f.State(r2), crew.Failed)
}

func lateResultSettles(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	r := f.Take(s)
	f.Sweep(31 * time.Second)
	wantState(t, f.State(r), crew.Unknown)
	// Another executor's claim on it is stale; the executor that ran it
	// settles it, even from a new session.
	other := f.Open("e2").Session
	_, err := f.Hub.Finish(ctx, other, r, ok(r, "x"))
	want(t, err, crew.ErrStaleDelivery)
	s2 := f.Open("e1").Session
	if _, err := f.Hub.Finish(ctx, s2, r, crew.Result{ID: "late", State: crew.Failed, Error: &crew.Error{Code: "exit", Message: "1"}}); err != nil {
		t.Fatal(err)
	}
	got, _ := f.Hub.Get(ctx, r.Kind, r.ID)
	if got.State != crew.Failed || got.Error == nil || got.Error.Code != "exit" {
		t.Fatalf("command %+v", got)
	}
}

func duplicates(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	r := f.Take(s)
	if dup, err := f.Hub.Ack(ctx, s, r); err != nil || !dup {
		t.Fatalf("second ack: %v %v", dup, err)
	}
	if _, err := f.Hub.Finish(ctx, s, r, ok(r, "res")); err != nil {
		t.Fatal(err)
	}
	if dup, err := f.Hub.Finish(ctx, s, r, ok(r, "res")); err != nil || !dup {
		t.Fatalf("duplicate result: %v %v", dup, err)
	}
	// The response was lost and the executor reconnected: still a duplicate.
	s2 := f.Open("e1").Session
	if dup, err := f.Hub.Finish(ctx, s2, r, ok(r, "res")); err != nil || !dup {
		t.Fatalf("duplicate after reconnect: %v %v", dup, err)
	}
	_, err := f.Hub.Finish(ctx, s2, r, ok(r, "other"))
	want(t, err, crew.ErrFinished)
	if st, _ := crew.FinishedState(err); st != crew.Succeeded {
		t.Fatalf("finished state %q", st)
	}
	_, err = f.Hub.Ack(ctx, s2, r)
	want(t, err, crew.ErrFinished)
}

func interruptNoReopen(t *testing.T, f *Fixture) {
	ctx := t.Context()
	queued := f.Enqueue(crew.Enqueue{Kind: "shell"})
	if c, err := f.Hub.Cancel(ctx, "shell", queued.ID, "nevermind"); err != nil || c.State != crew.Canceled || c.Reason != "nevermind" {
		t.Fatalf("cancel queued: %+v %v", c, err)
	}
	_, err := f.Hub.Cancel(ctx, "shell", queued.ID, "again")
	want(t, err, crew.ErrFinished)
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	r := f.Take(s)
	if _, err := f.Hub.Cancel(ctx, r.Kind, r.ID, "stop"); err != nil {
		t.Fatal(err)
	}
	b := f.Poll(s, 4)
	if len(b.Interrupts) != 1 || b.Interrupts[0].Ref != r || b.Interrupts[0].Reason != "stop" {
		t.Fatalf("interrupts %+v", b.Interrupts)
	}
	_, err = f.Hub.Finish(ctx, s, r, ok(r, "late"))
	want(t, err, crew.ErrFinished)
	if st, _ := crew.FinishedState(err); st != crew.Canceled {
		t.Fatalf("state %q", st)
	}
	wantState(t, f.State(r), crew.Canceled)
	// The refused result counts as the acknowledgement.
	if b := f.Poll(s, 0); len(b.Interrupts) != 0 {
		t.Fatalf("interrupt repeated: %+v", b.Interrupts)
	}
	// An explicit acknowledgement works too.
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	r2 := f.Take(s)
	if _, err := f.Hub.Cancel(ctx, r2.Kind, r2.ID, ""); err != nil {
		t.Fatal(err)
	}
	if err := f.Hub.AckInterrupt(ctx, s, r2); err != nil {
		t.Fatal(err)
	}
	if err := f.Hub.AckInterrupt(ctx, s, r2); err != nil {
		t.Fatal(err)
	}
	if b := f.Poll(s, 0); len(b.Interrupts) != 0 {
		t.Fatalf("interrupt after ack: %+v", b.Interrupts)
	}
	_, err = f.Hub.Ack(ctx, s, r2)
	want(t, err, crew.ErrFinished)
}

func expiry(t *testing.T, f *Fixture) {
	ctx := t.Context()
	byKind := f.Enqueue(crew.Enqueue{Kind: "fetch"})
	byCmd := f.Enqueue(crew.Enqueue{Kind: "shell", Expires: f.Clock.Now().Add(5 * time.Second)})
	f.Sweep(6 * time.Second)
	wantState(t, f.State(crew.Ref{Kind: "shell", ID: byCmd.ID}), crew.Expired)
	wantState(t, f.State(crew.Ref{Kind: "fetch", ID: byKind.ID}), crew.Queued)
	f.Sweep(time.Minute)
	got, _ := f.Hub.Get(ctx, "fetch", byKind.ID)
	if got.State != crew.Expired {
		t.Fatalf("command %+v", got)
	}
	// A command past its deadline is never delivered; the sweeper expires
	// it.
	late := f.Enqueue(crew.Enqueue{Kind: "shell", Expires: f.Clock.Now().Add(time.Second)})
	f.Clock.Advance(2 * time.Second)
	s := f.Open("e1").Session
	if b := f.Poll(s, 4); len(b.Commands) != 0 {
		t.Fatalf("delivered %+v", b)
	}
	f.Sweep(0)
	wantState(t, f.State(crew.Ref{Kind: "shell", ID: late.ID}), crew.Expired)
}

// expiryKept checks that a command returned to the queue before it ran
// keeps its start deadline, whether the sweeper returned it after the ack
// timeout or its session ended.
func expiryKept(t *testing.T, f *Fixture) {
	ctx := t.Context()
	swept := f.Enqueue(crew.Enqueue{Kind: "fetch"}) // expires in a minute
	released := f.Enqueue(crew.Enqueue{Kind: "fetch"})
	f.Clock.Advance(30 * time.Second)
	s := f.Open("e1").Session
	if b := f.Poll(s, 1); len(b.Commands) != 1 || b.Commands[0].ID != swept.ID {
		t.Fatalf("batch %+v", b)
	}
	f.Sweep(11 * time.Second) // past the ack timeout
	wantState(t, f.State(crew.Ref{Kind: "fetch", ID: swept.ID}), crew.Queued)
	if b := f.Poll(s, 2); len(b.Commands) != 2 {
		t.Fatalf("batch %+v", b)
	}
	if err := f.Hub.Close(ctx, s, "bye"); err != nil {
		t.Fatal(err)
	}
	f.Sweep(20 * time.Second) // past the minute from enqueueing
	for _, c := range []crew.Command{swept, released} {
		got, _ := f.Hub.Get(ctx, "fetch", c.ID)
		if got.State != crew.Expired || got.Delivery != 2-boolInt(c.ID == released.ID) {
			t.Fatalf("command %+v", got)
		}
	}
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// lateAck checks that an acknowledgement after the ack timeout, before the
// sweeper returned the command, starts it under the same delivery.
func lateAck(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	r := ref(f.Poll(s, 1).Commands[0])
	f.Clock.Advance(11 * time.Second)
	if dup, err := f.Hub.Ack(ctx, s, r); err != nil || dup {
		t.Fatalf("late ack: %v %v", dup, err)
	}
	f.Sweep(0)
	wantState(t, f.State(r), crew.Running)
	if _, err := f.Hub.Finish(ctx, s, r, ok(r, "r")); err != nil {
		t.Fatal(err)
	}
}

// kindsTakeTurns checks that a poll delivers each kind's oldest command
// first, and that the kinds take turns.
func kindsTakeTurns(t *testing.T, f *Fixture) {
	var shells []crew.Command
	for range 3 {
		shells = append(shells, f.Enqueue(crew.Enqueue{Kind: "shell"}))
	}
	fetch := f.Enqueue(crew.Enqueue{Kind: "fetch"})
	s := f.Open("e1").Session
	b := f.Poll(s, 2)
	if len(b.Commands) != 2 || b.Commands[0].ID != shells[0].ID || b.Commands[1].ID != fetch.ID {
		t.Fatalf("batch %+v", b.Commands)
	}
	b = f.Poll(s, 4)
	if len(b.Commands) != 4 || b.Commands[2].ID != shells[1].ID || b.Commands[3].ID != shells[2].ID {
		t.Fatalf("batch %+v", b.Commands)
	}
}

func draining(t *testing.T, f *Fixture) {
	ctx := t.Context()
	s := f.Open("e1").Session
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	r := f.Take(s)
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	if err := f.Hub.Drain(ctx, "e1"); err != nil {
		t.Fatal(err)
	}
	if err := f.Hub.Drain(ctx, "e1"); err != nil {
		t.Fatal(err)
	}
	b := f.Poll(s, 4)
	if !b.Draining || len(b.Commands) != 0 {
		t.Fatalf("batch %+v", b)
	}
	if st, err := f.Hub.Heartbeat(ctx, s); err != nil || !st.Draining {
		t.Fatalf("heartbeat %+v %v", st, err)
	}
	// Running work still finishes.
	if _, err := f.Hub.Finish(ctx, s, r, ok(r, "r")); err != nil {
		t.Fatal(err)
	}
	// The next process starts undrained and takes the queued command.
	s2 := f.Open("e1").Session
	f.Take(s2)
	if err := f.Hub.DrainSession(ctx, s2); err != nil {
		t.Fatal(err)
	}
	if e, _ := f.Hub.Executor(ctx, "e1"); !e.Draining {
		t.Fatalf("executor %+v", e)
	}
	want(t, f.Hub.DrainSession(ctx, s), crew.ErrStaleSession)
	want(t, f.Hub.Drain(ctx, "nobody"), crew.ErrNotFound)
}

func capabilityRouting(t *testing.T, f *Fixture) {
	ctx := t.Context()
	needsNew := f.Enqueue(crew.Enqueue{Kind: "fetch", Requires: []crew.Requirement{{Name: "browser", MinVersion: "2.0"}}})
	forE2 := f.Enqueue(crew.Enqueue{Kind: "fetch", Executor: "e2"})
	shell := f.Enqueue(crew.Enqueue{Kind: "shell"})
	open := func(id string, caps ...crew.Capability) crew.Session {
		o, err := f.Hub.Open(ctx, id, crew.Open{Capabilities: caps})
		if err != nil {
			t.Fatal(err)
		}
		return o.Session
	}
	old := open("e1", crew.Capability{Name: "browser", Version: "1.9"})
	if b := f.Poll(old, 10); len(b.Commands) != 0 {
		t.Fatalf("e1 got %+v", b.Commands)
	}
	e3 := open("e3", crew.Capability{Name: "browser", Version: "2.1"}, crew.Capability{Name: "shell"})
	b := f.Poll(e3, 10)
	ids := map[string]bool{}
	for _, c := range b.Commands {
		ids[c.ID] = true
	}
	if len(b.Commands) != 2 || !ids[needsNew.ID] || !ids[shell.ID] {
		t.Fatalf("e3 got %+v", b.Commands)
	}
	e2 := open("e2")
	if b := f.Poll(e2, 10); len(b.Commands) != 1 || b.Commands[0].ID != forE2.ID {
		t.Fatalf("e2 got %+v", b.Commands)
	}
	page, err := f.Hub.List(ctx, "fetch", crew.Query{Executor: "e2"})
	if err != nil || len(page.Items) != 1 || page.Items[0].State != crew.Delivered {
		t.Fatalf("list %+v %v", page, err)
	}
	page, err = f.Hub.List(ctx, "fetch", crew.Query{States: []crew.State{crew.Delivered}, Limit: 1})
	if err != nil || len(page.Items) != 1 || page.Next == "" {
		t.Fatalf("list %+v %v", page, err)
	}
}

// unmetVersionsSkipped checks that more queued commands than one claim
// scans, all needing a newer version, do not starve the commands behind
// them.
func unmetVersionsSkipped(t *testing.T, f *Fixture) {
	ctx := t.Context()
	newer := []crew.Requirement{{Name: "browser", MinVersion: "2.0"}}
	for range 120 {
		f.Enqueue(crew.Enqueue{Kind: "fetch", Requires: newer})
	}
	o, err := f.Hub.Open(ctx, "e1", crew.Open{Capabilities: []crew.Capability{{Name: "browser", Version: "1.9"}}})
	if err != nil {
		t.Fatal(err)
	}
	s := o.Session
	pollFor := func(id string) {
		t.Helper()
		for range 3 {
			b := f.Poll(s, 10)
			if len(b.Commands) == 1 && b.Commands[0].ID == id {
				if _, err := f.Hub.Ack(ctx, s, ref(b.Commands[0])); err != nil {
					t.Fatal(err)
				}
				return
			}
			if len(b.Commands) != 0 {
				t.Fatalf("got %+v", b.Commands)
			}
		}
		t.Fatalf("command %s never delivered", id)
	}
	pollFor(f.Enqueue(crew.Enqueue{Kind: "fetch", Requires: []crew.Requirement{{Name: "browser"}}}).ID)
	if b := f.Poll(s, 10); len(b.Commands) != 0 {
		t.Fatalf("got %+v", b.Commands)
	}
	// After reaching the end of the queue, a new command is found too.
	pollFor(f.Enqueue(crew.Enqueue{Kind: "fetch"}).ID)
}

func restart(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	queued := f.Enqueue(crew.Enqueue{Kind: "fetch"})
	s := f.Open("e1").Session
	running := f.Take(s)
	delivered := ref(f.Poll(s, 1).Commands[0])
	f.Restart()
	// The session, its holds and the queue survived.
	if dup, err := f.Hub.Ack(ctx, s, delivered); err != nil || dup {
		t.Fatalf("ack after restart: %v %v", dup, err)
	}
	if _, err := f.Hub.Finish(ctx, s, running, ok(running, "r")); err != nil {
		t.Fatal(err)
	}
	b := f.Poll(s, 4)
	if len(b.Commands) != 1 || b.Commands[0].ID != queued.ID {
		t.Fatalf("batch %+v", b)
	}
	// Generations keep counting after the restart.
	if o := f.Open("e1"); o.Session.Generation != s.Generation+1 || o.Fenced != s.Generation {
		t.Fatalf("opened %+v", o)
	}
	wantState(t, f.State(delivered), crew.Unknown)
	// The sweeper of the new engine handles deadlines from before.
	wantState(t, f.State(ref(b.Commands[0])), crew.Queued)
	f.Sweep(2 * time.Minute)
	wantState(t, f.State(ref(b.Commands[0])), crew.Expired)
}

func closeReleases(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	running := f.Take(s)
	delivered := ref(f.Poll(s, 1).Commands[0])
	if err := f.Hub.Close(ctx, s, "relaunch"); err != nil {
		t.Fatal(err)
	}
	if err := f.Hub.Close(ctx, s, "again"); err != nil {
		t.Fatal(err)
	}
	wantState(t, f.State(delivered), crew.Queued)
	wantState(t, f.State(running), crew.Running)
	e, err := f.Hub.Executor(ctx, "e1")
	if err != nil || e.Open || e.Online || e.Leaving != "relaunch" || e.Closed.IsZero() {
		t.Fatalf("executor %+v %v", e, err)
	}
	_, err = f.Hub.Poll(ctx, s, 1, 0)
	want(t, err, crew.ErrStaleSession)
	// The next process resumes the running command.
	o := f.Open("e1", running)
	if len(o.Resumed) != 1 || o.Fenced != 0 {
		t.Fatalf("opened %+v", o)
	}
	if _, err := f.Hub.Finish(ctx, o.Session, running, ok(running, "r")); err != nil {
		t.Fatal(err)
	}
}

func resolveUnknown(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	s := f.Open("e1").Session
	a := f.Take(s)
	b := f.Take(s)
	f.Sweep(31 * time.Second)
	wantState(t, f.State(a), crew.Unknown)
	c, err := f.Hub.Resolve(ctx, "shell", a.ID, crew.Resolution{State: crew.Succeeded, Output: map[string]int{"n": 1}, Reason: "checked"})
	if err != nil || c.State != crew.Succeeded || string(c.Output) != `{"n":1}` {
		t.Fatalf("resolve: %+v %v", c, err)
	}
	_, err = f.Hub.Resolve(ctx, "shell", a.ID, crew.Resolution{State: crew.Failed})
	want(t, err, crew.ErrFinished)
	c, err = f.Hub.Resolve(ctx, "shell", b.ID, crew.Resolution{State: crew.Queued})
	if err != nil || c.State != crew.Queued {
		t.Fatalf("rerun: %+v %v", c, err)
	}
	s2 := f.Open("e1").Session
	r := f.Take(s2)
	if r.ID != b.ID || r.Delivery != 2 {
		t.Fatalf("rerun delivery %+v", r)
	}
	f.Enqueue(crew.Enqueue{Kind: "shell"})
	q := f.Poll(s2, 2)
	_, err = f.Hub.Resolve(ctx, "shell", q.Commands[0].ID, crew.Resolution{State: crew.Failed, Error: &crew.Error{Code: "x"}})
	want(t, err, crew.ErrInvalid)
	_, err = f.Hub.Resolve(ctx, "shell", "nope", crew.Resolution{State: crew.Failed})
	want(t, err, crew.ErrNotFound)
}

func executorsAndPresence(t *testing.T, f *Fixture) {
	ctx := t.Context()
	f.Open("b")
	f.Open("a")
	list, err := f.Hub.Executors(ctx, "", 0)
	if err != nil || len(list) != 2 || list[0].ID != "a" || !list[0].Online || list[0].Generation != 1 {
		t.Fatalf("executors %+v %v", list, err)
	}
	if string(list[0].Info) != `{"v":"1"}` || len(list[0].Capabilities) != 1 || list[0].Capabilities[0].Version != "1.2.0" {
		t.Fatalf("executor %+v", list[0])
	}
	list, _ = f.Hub.Executors(ctx, "a", 1)
	if len(list) != 1 || list[0].ID != "b" {
		t.Fatalf("page %+v", list)
	}
	f.Clock.Advance(21 * time.Second)
	if e, _ := f.Hub.Executor(ctx, "a"); e.Online || !e.Open {
		t.Fatalf("stale executor %+v", e)
	}
	_, err = f.Hub.Executor(ctx, "nobody")
	want(t, err, crew.ErrNotFound)
}
