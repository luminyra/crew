package crew

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/tide"
)

// Config configures a [Hub].
type Config struct {
	// Engine runs the commands. crew registers one tide kind per command
	// kind on it. The engine's sweeper must run (Engine.SweepJob): it
	// returns unacknowledged commands to the queue, fires lease expiries
	// and expires commands.
	Engine *tide.Engine
	// Store keeps executors and interrupts: a [SQLStore] on the
	// cask DB of the engine's tide SQL store, or a [MemoryStore] with a
	// tide memory store.
	Store Store
	// Kinds lists the command kinds.
	Kinds []Kind
	// Topic, when set, is the dove topic of the [Notice] staged when a
	// command finishes or becomes Unknown. The tide SQL store must then
	// have an outbox.
	Topic string
	// AckTimeout is how long a delivered command waits for the executor's
	// acknowledgement before it returns to the queue. Zero means 30
	// seconds.
	AckTimeout time.Duration
	// LeaseTTL is how long a running command stays leased without a poll
	// or heartbeat from its session. When it lapses, the command is retried
	// or becomes Unknown, per its kind. Zero means one minute.
	LeaseTTL time.Duration
	// HeartbeatTimeout is how long a session counts as online after its
	// last request. Zero means 45 seconds. Keep it below LeaseTTL.
	HeartbeatTimeout time.Duration
	// MaxPollWait caps how long a poll waits for work. Zero means 25
	// seconds. Keep it below HeartbeatTimeout.
	MaxPollWait time.Duration
	// PollInterval is how often a waiting poll or WebSocket session checks
	// the database, for work enqueued on other replicas. Work enqueued
	// through this Hub wakes the polls it concerns at once. Zero means 2
	// seconds.
	PollInterval time.Duration
	// MaxBatch caps the commands one poll returns. Zero means 32.
	MaxBatch int
	// Now returns the current time. Nil uses time.Now. Give the engine the
	// same clock.
	Now func() time.Time
	// Logger receives failures that crew cannot return, and observer
	// panics. Nil uses slog.Default().
	Logger *slog.Logger
	// Observe, when set, is called after each committed session and
	// command event, for metrics, traces and audit logs. It must be quick;
	// a panic is recovered and logged.
	Observe func(ctx context.Context, e Event)
	groups  map[string]string
}

// SetExecutorGroup allows executor to claim commands addressed to group
// in addition to its own, subject to the same capability checks. The
// assignment is local to this hub and must come from trusted configuration,
// never the executor's announcement. The group shares the executor ID
// namespace: an executor named group can still take those commands too.
// Reserve that ID in the transport's Identify unless this is intended.
// Configure each member on every hub it polls before calling New.
func (c *Config) SetExecutorGroup(executor, group string) {
	if c.groups == nil {
		c.groups = make(map[string]string)
	}
	c.groups[executor] = group
}

// EventType names an [Event].
type EventType string

// Event types.
const (
	SessionOpened    EventType = "session.opened"
	SessionFenced    EventType = "session.fenced"
	SessionClosed    EventType = "session.closed"
	SessionDraining  EventType = "session.draining"
	CommandEnqueued  EventType = "command.enqueued"
	CommandDelivered EventType = "command.delivered"
	CommandAcked     EventType = "command.acked"
	CommandFinished  EventType = "command.finished"
	CommandReleased  EventType = "command.released"
	CommandCanceled  EventType = "command.canceled"
	InterruptAcked   EventType = "interrupt.acked"
	// RequestRejected reports a request refused as stale or finished; Err
	// says why.
	RequestRejected EventType = "request.rejected"
)

// Event describes something that happened, for Config.Observe.
type Event struct {
	Type       EventType
	Executor   string
	Generation int64
	Kind       string
	Command    string
	Delivery   int64
	State      State
	Err        error
	Time       time.Time
}

// Hub dispatches commands to executor sessions. It is safe for concurrent
// use, and hubs in several replicas can share a database.
type Hub struct {
	cfg     Config
	store   Store
	kinds   map[string]*kind
	order   []*kind
	log     *slog.Logger
	members map[string][]string

	// waiters holds, per executor, the wake signals of its waiting polls and
	// WebSocket sessions.
	mu      sync.Mutex
	waiters map[string]map[chan struct{}]bool

	// cursors holds, per executor and kind, where the executor's next
	// delivery claim continues after candidates its capabilities' versions
	// did not meet, so that they do not starve the commands behind them.
	cursorMu sync.Mutex
	cursors  map[cursorKey]string
}

type cursorKey struct{ executor, kind string }

// cursor returns where the executor's claims of kind continue.
func (h *Hub) cursor(executor, kind string) string {
	h.cursorMu.Lock()
	defer h.cursorMu.Unlock()
	return h.cursors[cursorKey{executor, kind}]
}

// setCursor sets where the executor's claims of kind continue; the empty
// cursor starts from the oldest command.
func (h *Hub) setCursor(executor, kind, after string) {
	h.cursorMu.Lock()
	defer h.cursorMu.Unlock()
	if after == "" {
		delete(h.cursors, cursorKey{executor, kind})
		return
	}
	h.cursors[cursorKey{executor, kind}] = after
}

// forgetCursors drops the executor's cursors.
func (h *Hub) forgetCursors(executor string) {
	h.cursorMu.Lock()
	defer h.cursorMu.Unlock()
	for k := range h.cursors {
		if k.executor == executor {
			delete(h.cursors, k)
		}
	}
}

// New registers the command kinds on the engine and returns a hub.
func New(cfg Config) (*Hub, error) {
	if cfg.Engine == nil {
		return nil, invalid("nil engine")
	}
	if cfg.Store == nil {
		return nil, invalid("nil store")
	}
	if len(cfg.Kinds) == 0 {
		return nil, invalid("no kinds")
	}
	for _, d := range []time.Duration{cfg.AckTimeout, cfg.LeaseTTL, cfg.HeartbeatTimeout, cfg.MaxPollWait, cfg.PollInterval} {
		if d < 0 {
			return nil, invalid("negative duration %v", d)
		}
	}
	if cfg.MaxBatch < 0 {
		return nil, invalid("negative MaxBatch")
	}
	cfg.AckTimeout = cmp.Or(cfg.AckTimeout, 30*time.Second)
	cfg.LeaseTTL = cmp.Or(cfg.LeaseTTL, time.Minute)
	cfg.HeartbeatTimeout = cmp.Or(cfg.HeartbeatTimeout, 45*time.Second)
	cfg.MaxPollWait = cmp.Or(cfg.MaxPollWait, 25*time.Second)
	cfg.PollInterval = cmp.Or(cfg.PollInterval, 2*time.Second)
	cfg.MaxBatch = cmp.Or(cfg.MaxBatch, 32)
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.groups = maps.Clone(cfg.groups)
	h := &Hub{cfg: cfg, store: cfg.Store, kinds: map[string]*kind{}, log: cfg.Logger, members: map[string][]string{},
		waiters: map[string]map[chan struct{}]bool{}, cursors: map[cursorKey]string{}}
	for executor, group := range cfg.groups {
		if executor == "" || group == "" || executor == anyExecutor || group == anyExecutor || group == executor {
			return nil, invalid("invalid group %q for executor %q", group, executor)
		}
		h.members[group] = append(h.members[group], executor)
	}
	if h.log == nil {
		h.log = slog.Default()
	}
	names := map[string]bool{}
	for _, k := range cfg.Kinds {
		if err := k.validate(); err != nil {
			return nil, err
		}
		if names[k.Name] {
			return nil, invalid("kind %q listed twice", k.Name)
		}
		names[k.Name] = true
	}
	for _, k := range cfg.Kinds {
		k.Requires = slices.Clone(k.Requires)
		t, err := tide.Register(cfg.Engine, h.spec(k))
		if err != nil {
			return nil, errs.Errorf("%w: %v", ErrInvalid, err)
		}
		kk := &kind{Kind: k, t: t}
		h.kinds[k.Name] = kk
		h.order = append(h.order, kk)
	}
	return h, nil
}

func (h *Hub) now() time.Time { return h.cfg.Now().UTC().Truncate(time.Microsecond) }

// wake wakes the waiting polls of the executor once the transaction in ctx
// commits, or every waiting poll for anyExecutor.
func (h *Hub) wake(ctx context.Context, executor string) {
	h.store.afterCommit(ctx, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if executor != anyExecutor {
			wakeAll(h.waiters[executor])
			for _, member := range h.members[executor] {
				wakeAll(h.waiters[member])
			}
			return
		}
		for _, signals := range h.waiters {
			wakeAll(signals)
		}
	})
}

func wakeAll(signals map[chan struct{}]bool) {
	for signal := range signals {
		select {
		case signal <- struct{}{}:
		default: // already signaled
		}
	}
}

// waiter registers a wake signal for a poll of the executor, until stop is
// called. A wake during a poll stays in the signal, so none is lost.
func (h *Hub) waiter(executor string) (signal <-chan struct{}, stop func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.waiters[executor] == nil {
		h.waiters[executor] = map[chan struct{}]bool{}
	}
	h.waiters[executor][ch] = true
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.waiters[executor], ch)
		if len(h.waiters[executor]) == 0 {
			delete(h.waiters, executor)
		}
	}
}

func (h *Hub) observe(ctx context.Context, e Event) {
	if h.cfg.Observe == nil {
		return
	}
	e.Time = h.now()
	if err := errs.Recover(func() { h.cfg.Observe(ctx, e) }); err != nil {
		h.log.ErrorContext(ctx, "crew: observer panicked", slog.Any("error", err))
	}
}

// observeAfter calls the observer once the transaction in ctx commits.
func (h *Hub) observeAfter(ctx context.Context, e Event) {
	if h.cfg.Observe == nil {
		return
	}
	h.store.afterCommit(ctx, func() { h.observe(context.WithoutCancel(ctx), e) })
}

func (h *Hub) kind(name string) (*kind, error) {
	k := h.kinds[name]
	if k == nil {
		return nil, invalid("unknown kind %q", name)
	}
	return k, nil
}

// Enqueue describes a new command.
type Enqueue struct {
	// Kind is the command's kind, one of Config.Kinds.
	Kind string
	// Key is the idempotency key, unique within the kind: Enqueue with a
	// key that a command already has returns that command and
	// ErrDuplicate. Empty means every Enqueue creates a command.
	Key string
	// Executor, when set, sends the command to that executor or one of
	// the members assigned to that name by Config.SetExecutorGroup.
	// Otherwise any executor whose capabilities meet Requires gets it.
	Executor string
	// Requires lists the capabilities the command needs, in addition to
	// its kind's.
	Requires []Requirement
	// Payload is the command's body, encoded as JSON. A []byte or
	// jsontext.Value is taken as JSON already.
	Payload any
	// Expires overrides the kind's Expiry: the command expires unless an
	// executor starts it by then.
	Expires time.Time
}

// Enqueue adds a command. It joins the transaction in ctx, so a command can
// be enqueued atomically with the application's own writes.
func (h *Hub) Enqueue(ctx context.Context, e Enqueue) (Command, error) {
	k, err := h.kind(e.Kind)
	if err != nil {
		return Command{}, err
	}
	payload, err := encodePayload(e.Payload)
	if err != nil {
		return Command{}, err
	}
	d := data{Payload: payload, Executor: e.Executor, Expires: e.Expires.UTC().Truncate(time.Microsecond)}
	d.Requires = append(slices.Clone(k.Requires), e.Requires...)
	for _, r := range d.Requires {
		if r.Name == "" {
			return Command{}, invalid("requirement without a name")
		}
	}
	if d.Expires.IsZero() && k.Expiry > 0 {
		d.Expires = h.now().Add(k.Expiry)
	}
	subject := e.Executor
	if subject == "" {
		subject = anyExecutor
	}
	var out Command
	err = h.store.tx(ctx, func(ctx context.Context) error {
		p, err := k.t.Start(ctx, tide.Start[data]{Key: e.Key, Subject: subject, Labels: labels(d.Requires), Data: d})
		out = k.command(p)
		if errors.Is(err, tide.ErrDuplicate) {
			return errs.Errorf("%w: kind %s key %s", ErrDuplicate, e.Kind, e.Key)
		}
		if err != nil {
			return fromTide(err, out.State, out.ID, 0)
		}
		h.observeAfter(ctx, Event{Type: CommandEnqueued, Kind: k.Name, Command: p.ID, Executor: e.Executor, State: Queued})
		return nil
	})
	if errors.Is(err, ErrDuplicate) {
		return out, err
	}
	if err != nil {
		return Command{}, err
	}
	return out, nil
}

// labels are the names of a command's requirements, which tide indexes so
// that a delivery claims only commands within an executor's capabilities.
func labels(reqs []Requirement) []string {
	out := make([]string, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, r.Name)
	}
	return out
}

func encodePayload(v any) (jsontext.Value, error) {
	var raw []byte
	switch p := v.(type) {
	case nil:
		return nil, nil
	case jsontext.Value:
		raw = p
	case []byte:
		raw = p
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, invalid("encode payload: %v", err)
		}
		return b, nil
	}
	if !jsontext.Value(raw).IsValid() {
		return nil, invalid("payload is not valid JSON")
	}
	return jsontext.Value(slices.Clone(raw)), nil
}

// Get returns a command.
func (h *Hub) Get(ctx context.Context, kindName, id string) (Command, error) {
	k, err := h.kind(kindName)
	if err != nil {
		return Command{}, err
	}
	p, err := k.t.Get(ctx, id)
	if err != nil {
		return Command{}, fromTide(err, "", id, 0)
	}
	return k.command(p), nil
}

// ByKey returns the command of the kind with the idempotency key.
func (h *Hub) ByKey(ctx context.Context, kindName, key string) (Command, error) {
	k, err := h.kind(kindName)
	if err != nil {
		return Command{}, err
	}
	p, err := k.t.ByKey(ctx, key)
	if err != nil {
		return Command{}, fromTide(err, "", key, 0)
	}
	return k.command(p), nil
}

// Query selects commands of a kind for [Hub.List].
type Query struct {
	// States restricts the result to these states. Empty means any.
	States []State
	// Executor, when set, restricts the result to commands sent to that
	// executor; "*" selects the commands routed by capability.
	Executor string
	// After is Page.Next of the previous page.
	After string
	// Limit caps the page size. Zero means 50; at most 1000.
	Limit int
}

// Page is a page of commands, oldest first. Next is empty on the last page.
type Page struct {
	Items []Command
	Next  string
}

// List returns a page of commands of the kind.
func (h *Hub) List(ctx context.Context, kindName string, q Query) (Page, error) {
	k, err := h.kind(kindName)
	if err != nil {
		return Page{}, err
	}
	tq := tide.Query{Subject: q.Executor, After: q.After, Limit: q.Limit}
	for _, st := range q.States {
		tq.States = append(tq.States, tide.State(st))
	}
	p, err := k.t.List(ctx, tq)
	if err != nil {
		return Page{}, fromTide(err, "", "", 0)
	}
	out := Page{Next: p.Next, Items: make([]Command, 0, len(p.Items))}
	for _, it := range p.Items {
		out.Items = append(out.Items, k.command(it))
	}
	return out, nil
}

// Cancel cancels a command that has not finished. A queued command is
// canceled at once. A delivered or running command is canceled too, and
// its session receives an interrupt with its next poll, or at once over a
// WebSocket; a result that arrives later is refused with ErrFinished and
// never reopens the command. Canceling a finished command returns
// ErrFinished with the command as it is.
func (h *Hub) Cancel(ctx context.Context, kindName, id, reason string) (Command, error) {
	k, err := h.kind(kindName)
	if err != nil {
		return Command{}, err
	}
	var out Command
	err = h.store.tx(ctx, func(ctx context.Context) error {
		p, err := k.t.Cancel(ctx, id, tide.Change[data]{Reason: reason})
		out = k.command(p)
		if errors.Is(err, tide.ErrDuplicate) {
			return finished(out.State, id)
		}
		if err != nil {
			return fromTide(err, out.State, id, 0)
		}
		h.observeAfter(ctx, Event{Type: CommandCanceled, Kind: k.Name, Command: id, Executor: p.Data.Holder,
			Delivery: p.Lease.Generation, State: Canceled})
		return nil
	})
	if err != nil && out.ID == "" {
		return Command{}, err
	}
	return out, err
}

// Resolution settles a command in the Unknown state.
type Resolution struct {
	// State is Succeeded or Failed to record the outcome, or Queued to run
	// the command again.
	State State
	// Output and Error are stored with a Succeeded or Failed outcome.
	Output any
	Error  *Error
	// Reason is stored as the reason the command ended.
	Reason string
}

// Resolve settles a command in the Unknown state, after the application
// found out what happened, such as by asking the external system. A
// command that a late result already settled returns ErrFinished.
func (h *Hub) Resolve(ctx context.Context, kindName, id string, r Resolution) (Command, error) {
	k, err := h.kind(kindName)
	if err != nil {
		return Command{}, err
	}
	var event string
	c := tide.Change[data]{Reason: r.Reason}
	switch r.State {
	case Succeeded:
		event = evConfirm
	case Failed:
		event = evDeny
	case Queued:
		event = evRerun
	default:
		return Command{}, invalid("resolution state %q", r.State)
	}
	if r.Output != nil {
		out, err := encodePayload(r.Output)
		if err != nil {
			return Command{}, err
		}
		c.Result = out
	}
	if r.Error != nil {
		e := *r.Error
		c.Update = func(d *data) error { d.Error = &e; return nil }
	}
	if r.State == Queued {
		// A rerun gets a fresh expiry window from the kind.
		var expires time.Time
		if k.Expiry > 0 {
			expires = h.now().Add(k.Expiry)
		}
		c.Deadline = expires
		c.Update = func(d *data) error { d.Expires = expires; return nil }
	}
	var out Command
	err = h.store.tx(ctx, func(ctx context.Context) error {
		p, err := k.t.Fire(ctx, id, event, c)
		out = k.command(p)
		if errors.Is(err, tide.ErrTransition) {
			return errs.Errorf("%w: command %s is %s, not unknown", ErrInvalid, id, p.State)
		}
		if err != nil {
			return fromTide(err, out.State, id, 0)
		}
		return nil
	})
	if err != nil && out.ID == "" {
		return Command{}, err
	}
	return out, err
}

// Executor is an executor as the hub knows it.
type Executor struct {
	ID string
	// Generation is the generation of the latest session.
	Generation int64
	// Open reports whether the latest session is open, and Online whether
	// it is open and made a request within Config.HeartbeatTimeout.
	Open, Online bool
	// Draining reports whether the session takes no new commands.
	Draining     bool
	Capabilities []Capability
	// Info is what the executor sent when it opened the session, such as
	// its version and host name.
	Info jsontext.Value
	// Leaving is the reason given when the session closed.
	Leaving              string
	Opened, Seen, Closed time.Time
}

func (h *Hub) executor(e executor) Executor {
	return Executor{
		ID: e.ID, Generation: e.Generation, Open: e.Open, Draining: e.Draining,
		Online:       e.Open && h.now().Sub(e.Seen) < h.cfg.HeartbeatTimeout,
		Capabilities: e.Capabilities, Info: compact(e.Info), Leaving: e.Leaving,
		Opened: e.Opened, Seen: e.Seen, Closed: e.Closed,
	}
}

// Executor returns an executor, or ErrNotFound if it never opened a
// session.
func (h *Hub) Executor(ctx context.Context, id string) (Executor, error) {
	e, ok, err := h.store.lockExecutor(ctx, id, false)
	if err != nil {
		return Executor{}, err
	}
	if !ok {
		return Executor{}, notFound("executor", id)
	}
	return h.executor(e), nil
}

// Executors returns up to limit executors with IDs after the given one,
// in ID order. A limit of zero means 100.
func (h *Hub) Executors(ctx context.Context, after string, limit int) ([]Executor, error) {
	if limit < 0 || limit > 1000 {
		return nil, invalid("limit %d outside 0 to 1000", limit)
	}
	if limit == 0 {
		limit = 100
	}
	rows, err := h.store.executors(ctx, after, limit)
	if err != nil {
		return nil, err
	}
	out := make([]Executor, 0, len(rows))
	for _, e := range rows {
		out = append(out, h.executor(e))
	}
	return out, nil
}

// Drain stops delivering new commands to the executor's current session,
// for example before an upgrade. The session learns it from its next poll
// or heartbeat; commands it holds still finish. A new session of the
// executor starts undrained.
func (h *Hub) Drain(ctx context.Context, executorID string) error {
	return h.store.tx(ctx, func(ctx context.Context) error {
		e, ok, err := h.store.lockExecutor(ctx, executorID, true)
		if err != nil {
			return err
		}
		if !ok {
			return notFound("executor", executorID)
		}
		return h.drain(ctx, e)
	})
}

func (h *Hub) drain(ctx context.Context, e executor) error {
	if e.Draining || !e.Open {
		return nil
	}
	e.Draining = true
	if err := h.store.saveExecutor(ctx, e); err != nil {
		return err
	}
	h.wake(ctx, e.ID)
	h.observeAfter(ctx, Event{Type: SessionDraining, Executor: e.ID, Generation: e.Generation})
	return nil
}
