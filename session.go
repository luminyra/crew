package crew

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"slices"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/tide"
)

// This file holds the executor side of the hub: the operations the HTTP
// and WebSocket transports expose. Custom transports can call them
// directly.

// Session identifies an executor session: the executor and the generation
// that Open returned. Every request of the session carries it.
type Session struct {
	Executor   string
	Generation int64
}

// Ref names a command an executor holds, under one delivery.
type Ref struct {
	Kind     string `json:"kind"`
	ID       string `json:"id"`
	Delivery int64  `json:"delivery"`
}

// Open describes a new session.
type Open struct {
	// Capabilities replaces the executor's capabilities.
	Capabilities []Capability
	// Info is opaque JSON describing the executor, such as its version.
	Info jsontext.Value
	// Resume lists commands that the executor is still running from an
	// earlier session, such as after a reconnect without a restart. Those
	// that the earlier session still holds under the same delivery move to
	// the new session; the others are reported as Gone and must stop.
	Resume []Ref
}

// Opened is the result of [Hub.Open].
type Opened struct {
	Session Session
	// Fenced is the generation of the session this one replaced while it
	// was still open, or zero.
	Fenced int64
	// Resumed lists the commands moved to the new session, and Gone those
	// of Open.Resume that it does not hold.
	Resumed, Gone []Ref
	// LeaseTTL, HeartbeatTimeout and MaxPollWait are the hub's settings:
	// poll or heartbeat well within HeartbeatTimeout, and never wait
	// longer than MaxPollWait.
	LeaseTTL, HeartbeatTimeout, MaxPollWait time.Duration
}

// Open starts a new session of the executor and returns its generation,
// one more than the previous session's. The previous session is fenced: its
// requests fail with ErrStaleSession from now on. The commands it held are
// moved to the new session if listed in Open.Resume, and otherwise
// released per their kind: unacknowledged ones return to the queue,
// acknowledged idempotent ones are queued again within MaxAttempts, and
// acknowledged ones that are not idempotent become Unknown.
func (h *Hub) Open(ctx context.Context, executorID string, o Open) (Opened, error) {
	if executorID == "" {
		return Opened{}, invalid("empty executor ID")
	}
	for _, c := range o.Capabilities {
		if c.Name == "" {
			return Opened{}, invalid("capability without a name")
		}
	}
	if len(o.Info) != 0 && !o.Info.IsValid() {
		return Opened{}, invalid("info is not valid JSON")
	}
	var out Opened
	err := h.store.tx(ctx, func(ctx context.Context) error {
		out = Opened{LeaseTTL: h.cfg.LeaseTTL, HeartbeatTimeout: h.cfg.HeartbeatTimeout, MaxPollWait: h.cfg.MaxPollWait}
		now := h.now()
		if err := h.store.reserve(ctx, executorID); err != nil {
			return err
		}
		e, _, err := h.store.lockExecutor(ctx, executorID, true)
		if err != nil {
			return err
		}
		if e.Open {
			out.Fenced = e.Generation
		}
		e = executor{
			ID: executorID, Generation: e.Generation + 1, Open: true,
			Capabilities: slices.Clone(o.Capabilities), Info: slices.Clone(o.Info), Opened: now, Seen: now,
		}
		if err := h.store.saveExecutor(ctx, e); err != nil {
			return err
		}
		out.Session = Session{Executor: executorID, Generation: e.Generation}
		resume := map[string]Ref{}
		for _, r := range o.Resume {
			resume[r.ID] = r
		}
		held, err := h.leases(ctx, tide.Query{LeaseOwner: executorID})
		if err != nil {
			return err
		}
		for _, l := range held {
			r, ok := resume[l.p.ID]
			if ok && r.Kind == l.k.Name && r.Delivery == l.p.Lease.Generation {
				if err := h.resume(ctx, l); err != nil {
					return err
				}
				out.Resumed = append(out.Resumed, r)
				delete(resume, r.ID)
				continue
			}
			if err := h.release(ctx, l, e.Generation-1, "session fenced"); err != nil {
				return err
			}
		}
		for _, r := range o.Resume {
			if _, gone := resume[r.ID]; gone {
				out.Gone = append(out.Gone, r)
			}
		}
		ints, err := h.store.interrupts(ctx, executorID)
		if err != nil {
			return err
		}
		for _, i := range ints {
			if err := h.store.deleteInterrupt(ctx, i.Command); err != nil {
				return err
			}
		}
		if out.Fenced != 0 {
			h.observeAfter(ctx, Event{Type: SessionFenced, Executor: executorID, Generation: out.Fenced})
		}
		h.observeAfter(ctx, Event{Type: SessionOpened, Executor: executorID, Generation: e.Generation})
		h.wake(ctx, executorID) // ends the polls of the previous session
		return nil
	})
	if err != nil {
		return Opened{}, err
	}
	return out, nil
}

// held is a command leased to an executor: delivered to or run by its
// session. The lease owner is the executor; the executor row fences its
// sessions, and Open resumes or releases what the previous one held.
type held struct {
	k *kind
	p tide.Process[data]
}

// leases lists the commands leased to the executor, kind by kind, oldest
// first within a kind.
func (h *Hub) leases(ctx context.Context, q tide.Query) ([]held, error) {
	var out []held
	for _, k := range h.order {
		q.After, q.Limit = "", 1000
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			page, err := k.t.List(ctx, q)
			if err != nil {
				return nil, err
			}
			for _, p := range page.Items {
				out = append(out, held{k, p})
			}
			if page.Next == "" {
				break
			}
			q.After = page.Next
		}
	}
	return out, nil
}

// resume renews the lease of a running command that a new session of its
// executor takes over. A delivered one keeps its acknowledgement deadline.
func (h *Hub) resume(ctx context.Context, l held) error {
	if State(l.p.State) != Running {
		return nil
	}
	_, err := l.k.t.Heartbeat(ctx, l.p.ID, l.p.Lease, h.cfg.LeaseTTL)
	return err
}

// release returns a command that session gen of its executor held,
// because the session ended without it, per the kind's policy. A command
// that returns to the queue keeps its start deadline (Spec.DeadlineFor).
func (h *Hub) release(ctx context.Context, l held, gen int64, reason string) error {
	k, p := l.k, l.p
	c := tide.Change[data]{Lease: p.Lease, Reason: reason}
	var event string
	switch {
	case State(p.State) == Delivered:
		event = evRelease
	case k.Idempotent && p.Attempts < k.attempts():
		event = evRequeue
	case k.Idempotent:
		event, c.Reason = evGiveUp, reasonExhausted
	default:
		event = evAbandon
	}
	if _, err := k.t.Fire(ctx, p.ID, event, c); err != nil {
		return err
	}
	h.observeAfter(ctx, Event{Type: CommandReleased, Executor: p.Lease.Owner, Generation: gen,
		Kind: k.Name, Command: p.ID, Delivery: p.Lease.Generation, State: State(p.State)})
	return nil
}

// current locks the executor and checks that s is its open session.
func (h *Hub) current(ctx context.Context, s Session, exclusive bool) (executor, error) {
	e, ok, err := h.store.lockExecutor(ctx, s.Executor, exclusive)
	if err != nil {
		return executor{}, err
	}
	if !ok || !e.Open || e.Generation != s.Generation {
		return executor{}, staleSession(s.Executor, s.Generation)
	}
	return e, nil
}

// reject reports a refused request to the observer.
func (h *Hub) reject(ctx context.Context, s Session, r Ref, err error) error {
	if err != nil && (errors.Is(err, ErrStaleSession) || errors.Is(err, ErrStaleDelivery) || errors.Is(err, ErrFinished)) {
		h.observe(ctx, Event{Type: RequestRejected, Executor: s.Executor, Generation: s.Generation,
			Kind: r.Kind, Command: r.ID, Delivery: r.Delivery, Err: err})
	}
	return err
}

// Close ends the session. Commands it holds that were not acknowledged
// return to the queue at once. Running ones keep their lease, so that the
// next session can resume them; if none does, the lease expires and the
// kind's policy applies. Closing a session that is already closed or
// fenced succeeds.
func (h *Hub) Close(ctx context.Context, s Session, leaving string) error {
	return h.store.tx(ctx, func(ctx context.Context) error {
		e, ok, err := h.store.lockExecutor(ctx, s.Executor, true)
		if err != nil {
			return err
		}
		if !ok || !e.Open || e.Generation != s.Generation {
			return nil
		}
		e.Open, e.Closed, e.Leaving = false, h.now(), leaving
		if err := h.store.saveExecutor(ctx, e); err != nil {
			return err
		}
		held, err := h.leases(ctx, tide.Query{LeaseOwner: s.Executor})
		if err != nil {
			return err
		}
		for _, l := range held {
			if State(l.p.State) == Delivered {
				if err := h.release(ctx, l, s.Generation, "session closed"); err != nil {
					return err
				}
			}
		}
		h.observeAfter(ctx, Event{Type: SessionClosed, Executor: s.Executor, Generation: s.Generation})
		h.forgetCursors(s.Executor)
		h.wake(ctx, s.Executor) // ends the session's polls
		return nil
	})
}

// Status is what a heartbeat returns.
type Status struct {
	// Draining reports that the session takes no new commands.
	Draining bool
}

// Heartbeat marks the session as alive and renews the leases of the
// commands it runs. Polls do the same.
func (h *Hub) Heartbeat(ctx context.Context, s Session) (Status, error) {
	var st Status
	err := h.store.tx(ctx, func(ctx context.Context) error {
		e, err := h.current(ctx, s, true)
		if err != nil {
			return err
		}
		st.Draining = e.Draining
		return h.alive(ctx, s)
	})
	return st, h.reject(ctx, s, Ref{}, err)
}

// DrainSession puts the session into draining mode, as [Hub.Drain] does
// from the application's side.
func (h *Hub) DrainSession(ctx context.Context, s Session) error {
	err := h.store.tx(ctx, func(ctx context.Context) error {
		e, err := h.current(ctx, s, true)
		if err != nil {
			return err
		}
		return h.drain(ctx, e)
	})
	return h.reject(ctx, s, Ref{}, err)
}

// alive records the session's activity and renews the leases of its
// running commands that are past half their TTL.
func (h *Hub) alive(ctx context.Context, s Session) error {
	now := h.now()
	if ok, err := h.store.touch(ctx, s.Executor, s.Generation, now); err != nil {
		return err
	} else if !ok {
		return staleSession(s.Executor, s.Generation)
	}
	q := tide.Query{LeaseOwner: s.Executor, States: []tide.State{tide.State(Running)}}
	// Older Tide stores rely on the expiry check below.
	if filter, ok := any(q).(interface{ WithLeaseExpiresBy(time.Time) tide.Query }); ok {
		q = filter.WithLeaseExpiresBy(now.Add(h.cfg.LeaseTTL / 2))
	}
	held, err := h.leases(ctx, q)
	if err != nil {
		return err
	}
	for _, l := range held {
		p := l.p
		if p.Lease.Expires.Sub(now) > h.cfg.LeaseTTL/2 {
			continue
		}
		if _, err := l.k.t.Heartbeat(ctx, p.ID, p.Lease, h.cfg.LeaseTTL); err != nil &&
			!errors.Is(err, tide.ErrStaleLease) && !errors.Is(err, tide.ErrFinished) {
			return err // a lease the sweeper or a cancel just ended is no error
		}
	}
	return nil
}

// Assignment is a command delivered to a session.
type Assignment struct {
	Kind, ID, Key string
	// Delivery numbers this delivery of the command; the executor sends it
	// back with every request about the command.
	Delivery int64
	// Attempt is the number of the execution that acknowledging starts.
	Attempt int
	Payload jsontext.Value
	// Expires is when the command expires unless acknowledged; zero means
	// never.
	Expires time.Time
}

// Interrupt asks the session to stop a command that was canceled.
type Interrupt struct {
	Ref
	Reason string
}

// Batch is the result of a poll.
type Batch struct {
	// Commands lists commands for the session: new deliveries, and earlier
	// deliveries to this session that it has not acknowledged yet, in case
	// a response was lost. Deduplicate them by ID and Delivery.
	Commands []Assignment
	// Interrupts lists commands to stop. Acknowledge each with
	// AckInterrupt; they repeat until then.
	Interrupts []Interrupt
	// Draining reports that the session takes no new commands.
	Draining bool
}

func (b Batch) empty() bool { return len(b.Commands) == 0 && len(b.Interrupts) == 0 }

// Poll returns commands and interrupts for the session, waiting up to
// wait (capped at Config.MaxPollWait) for some to arrive. max is how many
// commands the session can take now; with max zero, Poll only waits for
// interrupts. Poll also counts as a heartbeat.
//
// A command is delivered, not handed over: it stays the session's until
// acknowledged, and returns to the queue if the acknowledgement does not
// arrive within Config.AckTimeout or the session ends. Nothing is lost if
// the response never reaches the executor.
func (h *Hub) Poll(ctx context.Context, s Session, max int, wait time.Duration) (Batch, error) {
	if max < 0 {
		return Batch{}, invalid("negative max")
	}
	wait = min(wait, h.cfg.MaxPollWait)
	deadline := h.cfg.Now().Add(wait)
	var draining *bool
	signal, stop := h.waiter(s.Executor)
	defer stop()
	for {
		b, err := h.pollOnce(ctx, s, max)
		if err != nil {
			return Batch{}, h.reject(ctx, s, Ref{}, err)
		}
		if draining == nil {
			draining = &b.Draining
		}
		left := deadline.Sub(h.cfg.Now())
		if !b.empty() || b.Draining != *draining || left <= 0 {
			return b, nil
		}
		t := time.NewTimer(min(left, h.cfg.PollInterval))
		select {
		case <-ctx.Done():
			t.Stop()
			return Batch{}, ctx.Err()
		case <-signal:
		case <-t.C:
		}
		t.Stop()
	}
}

// pollOnce is one poll without waiting.
func (h *Hub) pollOnce(ctx context.Context, s Session, max int) (Batch, error) {
	var b Batch
	var delivered []Event
	err := h.store.tx(ctx, func(ctx context.Context) error {
		b, delivered = Batch{}, nil
		e, err := h.current(ctx, s, true)
		if err != nil {
			return err
		}
		if err := h.alive(ctx, s); err != nil {
			return err
		}
		b.Draining = e.Draining
		ints, err := h.store.interrupts(ctx, s.Executor)
		if err != nil {
			return err
		}
		for _, i := range ints {
			b.Interrupts = append(b.Interrupts, Interrupt{Kind: i.Kind, ID: i.Command, Delivery: i.Delivery, Reason: i.Reason})
		}
		held, err := h.leases(ctx, tide.Query{LeaseOwner: s.Executor, States: []tide.State{tide.State(Delivered)}})
		if err != nil {
			return err
		}
		for _, l := range held {
			if len(b.Commands) < h.cfg.MaxBatch {
				b.Commands = append(b.Commands, assignment(l.k, l.p))
			}
		}
		want := min(max, h.cfg.MaxBatch) - len(held)
		if e.Draining || want <= 0 {
			return nil
		}
		got, err := h.deliver(ctx, e, want)
		for _, a := range got {
			b.Commands = append(b.Commands, a)
			delivered = append(delivered, Event{Type: CommandDelivered, Executor: s.Executor, Generation: s.Generation,
				Kind: a.Kind, Command: a.ID, Delivery: a.Delivery, State: Delivered})
		}
		return err
	})
	if err != nil {
		return Batch{}, err
	}
	for _, ev := range delivered {
		h.observe(ctx, ev)
	}
	return b, nil
}

func assignment(k *kind, p tide.Process[data]) Assignment {
	a := Assignment{Kind: k.Name, ID: p.ID, Key: p.Key, Delivery: p.Lease.Generation, Attempt: p.Attempts + 1,
		Payload: compact(p.Data.Payload)}
	if p.Attempts == 0 {
		a.Expires = p.Data.Expires
	}
	return a
}

// deliver delivers up to want queued commands to the executor's session:
// those sent to it and those whose requirements its capabilities meet. A
// delivery claims the command for the executor with the ack timeout as the
// lease, without counting an attempt. Each kind gives its oldest command
// first, and the kinds take turns, so that one busy kind does not starve
// the others. Commands past their start deadline are left to the sweeper.
//
// When the versions of a run of commands are not met, the claim stops after
// tide's scan limit; the executor's next delivery continues after them, and
// starts from the oldest again once it reaches the end of the queue.
func (h *Hub) deliver(ctx context.Context, e executor, want int) ([]Assignment, error) {
	names := make([]string, 0, len(e.Capabilities)) // non-nil: no capabilities admits unlabeled commands only
	for _, c := range e.Capabilities {
		names = append(names, c.Name)
	}
	claim := tide.Claim[data]{
		Event: evDeliver, Owner: e.ID, TTL: h.cfg.AckTimeout,
		Change: tide.Change[data]{Update: func(d *data) error { d.Holder = e.ID; return nil }},
		Filter: tide.Filter[data]{
			Subjects:    []string{e.ID, anyExecutor},
			Within:      names,
			SkipOverdue: true,
			Match:       func(p tide.Process[data]) bool { return meets(e.Capabilities, p.Data.Requires) },
		},
	}
	if group := h.cfg.groups[e.ID]; group != "" {
		claim.Filter.Subjects = append(claim.Filter.Subjects, group)
	}
	var out []Assignment
	kinds := slices.Clone(h.order)
	for len(out) < want && len(kinds) > 0 {
		for i := 0; i < len(kinds) && len(out) < want; {
			name := kinds[i].Name
			claim.Filter.After = h.cursor(e.ID, name)
			p, err := kinds[i].t.ClaimNextWith(ctx, claim)
			if se, ok := errors.AsType[*tide.ScanError](err); ok {
				h.setCursor(e.ID, name, se.After)
				kinds = slices.Delete(kinds, i, i+1)
				continue
			}
			if errors.Is(err, tide.ErrNoWork) {
				if claim.Filter.After != "" {
					h.setCursor(e.ID, name, "") // the end: look from the oldest again
					continue
				}
				kinds = slices.Delete(kinds, i, i+1)
				continue
			}
			if err != nil {
				return out, err
			}
			out = append(out, assignment(kinds[i], p))
			i++
		}
	}
	return out, nil
}

// locate reads the command a request names and checks that the session
// holds it under the delivery: the executor holds the lease of that
// generation. A command that ended returns ErrFinished.
func (h *Hub) locate(ctx context.Context, s Session, r Ref) (*kind, tide.Process[data], error) {
	k, err := h.kind(r.Kind)
	if err != nil {
		return nil, tide.Process[data]{}, err
	}
	p, err := k.t.Get(ctx, r.ID)
	if err != nil {
		return nil, p, fromTide(err, "", r.ID, r.Delivery)
	}
	if p.Finished() {
		return k, p, finished(State(p.State), p.ID)
	}
	if p.Lease.Owner != s.Executor || p.Lease.Generation != r.Delivery {
		return k, p, staleDelivery(r.ID, r.Delivery)
	}
	return k, p, nil
}

// claim acknowledges a delivered command for the session, and returns the
// running command. The acknowledgement continues the delivery's lease, so
// the delivery number stays; an acknowledgement deadline that passed
// without the sweeper returning the command is renewed first.
func (h *Hub) claim(ctx context.Context, k *kind, p tide.Process[data], s Session) (tide.Process[data], bool, error) {
	if State(p.State) == Running {
		return p, true, nil
	}
	if !p.Lease.Held(h.now()) {
		var err error
		if p, err = k.t.Heartbeat(ctx, p.ID, p.Lease, h.cfg.AckTimeout); err != nil {
			return p, false, fromTide(err, State(p.State), p.ID, p.Lease.Generation)
		}
	}
	q, err := k.t.ClaimWith(ctx, p.ID, tide.Claim[data]{
		Event: evAck, Owner: s.Executor, TTL: h.cfg.LeaseTTL, Change: tide.Change[data]{Lease: p.Lease},
	})
	if err != nil {
		return q, false, fromTide(err, State(q.State), p.ID, p.Lease.Generation)
	}
	h.observeAfter(ctx, Event{Type: CommandAcked, Executor: s.Executor, Generation: s.Generation, Kind: k.Name,
		Command: p.ID, Delivery: p.Lease.Generation, State: Running})
	return q, false, nil
}

// Ack acknowledges a delivered command: the executor starts working on
// it. Acknowledge before causing any effect, because an unacknowledged
// command may be delivered again. It reports whether the command was
// already acknowledged, which is success too. A command canceled in the
// meantime returns ErrFinished: do not run it.
func (h *Hub) Ack(ctx context.Context, s Session, r Ref) (duplicate bool, err error) {
	err = h.store.tx(ctx, func(ctx context.Context) error {
		if _, err := h.current(ctx, s, false); err != nil {
			return err
		}
		k, p, err := h.locate(ctx, s, r)
		if err != nil {
			return err
		}
		_, duplicate, err = h.claim(ctx, k, p, s)
		return err
	})
	return duplicate, h.reject(ctx, s, r, err)
}

// Progress records the progress of a command the session holds, as
// opaque JSON; the latest report replaces the previous one. A delivered
// command is acknowledged first.
func (h *Hub) Progress(ctx context.Context, s Session, r Ref, progress jsontext.Value) error {
	if len(progress) == 0 || !progress.IsValid() {
		return invalid("progress is not valid JSON")
	}
	err := h.store.tx(ctx, func(ctx context.Context) error {
		if _, err := h.current(ctx, s, false); err != nil {
			return err
		}
		k, p, err := h.locate(ctx, s, r)
		if err != nil {
			return err
		}
		if p, _, err = h.claim(ctx, k, p, s); err != nil {
			return err
		}
		_, err = k.t.Report(ctx, p.ID, p.Lease, tide.Report{Progress: progress})
		return fromTide(err, State(p.State), p.ID, r.Delivery)
	})
	return h.reject(ctx, s, r, err)
}

// Result is the outcome of a command, reported by its executor.
type Result struct {
	// ID identifies the result; the executor generates it once per
	// execution, and sends it again with every retry. A result whose ID
	// was already accepted is acknowledged as a duplicate.
	ID string
	// State is Succeeded or Failed.
	State  State
	Output jsontext.Value
	Error  *Error
}

// Finish records the result of a command the session holds, which
// finishes it; a delivered command is acknowledged first. It reports
// whether the result was a duplicate of the accepted one, which is
// success: a duplicate is recognized by its ID even from a later session.
// A command that ended otherwise, such as canceled, returns ErrFinished;
// a command the session does not hold returns ErrStaleDelivery.
//
// A result for a command in the Unknown state settles it when it comes
// from the executor and delivery that ran it, through the executor's
// current session: a resumed or reconnected process may report it, a
// fenced one may not.
func (h *Hub) Finish(ctx context.Context, s Session, r Ref, res Result) (duplicate bool, err error) {
	var event string
	switch res.State {
	case Succeeded:
		event = evSucceed
	case Failed:
		event = evFail
	default:
		return false, invalid("result state %q", res.State)
	}
	if res.ID == "" {
		return false, invalid("result without an ID")
	}
	if len(res.Output) != 0 && !res.Output.IsValid() {
		return false, invalid("output is not valid JSON")
	}
	var refused error
	err = h.store.tx(ctx, func(ctx context.Context) error {
		duplicate, refused = false, nil
		e, ok, err := h.store.lockExecutor(ctx, s.Executor, false)
		if err != nil {
			return err
		}
		k, err := h.kind(r.Kind)
		if err != nil {
			return err
		}
		p, err := k.t.Get(ctx, r.ID)
		if err != nil {
			return fromTide(err, "", r.ID, r.Delivery)
		}
		mine := p.Data.Holder == s.Executor && p.Lease.Generation == r.Delivery
		if p.Finished() {
			if mine {
				if err := h.store.deleteInterrupt(ctx, p.ID); err != nil {
					return err
				}
			}
			if p.Data.ResultID == res.ID && mine {
				duplicate = true
				return nil
			}
			// Commit the interrupt's removal: the refusal tells the
			// executor as much as an acknowledgement would.
			refused = finished(State(p.State), p.ID)
			return nil
		}
		c := tide.Change[data]{
			Update: func(d *data) error {
				d.ResultID = res.ID
				d.Error = res.Error
				return nil
			},
		}
		if len(res.Output) != 0 {
			c.Result = res.Output
		}
		if !ok || !e.Open || e.Generation != s.Generation {
			return staleSession(s.Executor, s.Generation)
		}
		if State(p.State) == Unknown {
			if !mine {
				return staleDelivery(r.ID, r.Delivery)
			}
			if event == evSucceed {
				event = evConfirm
			} else {
				event = evDeny
			}
			q, err := k.t.Fire(ctx, p.ID, event, c)
			if err != nil {
				return fromTide(err, State(p.State), p.ID, r.Delivery)
			}
			h.observeAfter(ctx, Event{Type: CommandFinished, Executor: s.Executor, Generation: s.Generation, Kind: k.Name,
				Command: p.ID, Delivery: r.Delivery, State: State(q.State)})
			return nil
		}
		if k, p, err = h.locate(ctx, s, r); err != nil {
			return err
		}
		if p, _, err = h.claim(ctx, k, p, s); err != nil {
			return err
		}
		c.Lease = p.Lease
		q, err := k.t.Fire(ctx, p.ID, event, c)
		if err != nil {
			return fromTide(err, State(q.State), p.ID, r.Delivery)
		}
		h.observeAfter(ctx, Event{Type: CommandFinished, Executor: s.Executor, Generation: s.Generation, Kind: k.Name,
			Command: p.ID, Delivery: r.Delivery, State: State(q.State)})
		return nil
	})
	if err == nil {
		err = refused
	}
	return duplicate, h.reject(ctx, s, r, err)
}

// AckInterrupt acknowledges an interrupt: the executor stopped the
// command, or never had it. Acknowledging one that is gone succeeds.
func (h *Hub) AckInterrupt(ctx context.Context, s Session, r Ref) error {
	err := h.store.tx(ctx, func(ctx context.Context) error {
		if _, err := h.current(ctx, s, false); err != nil {
			return err
		}
		ints, err := h.store.interrupts(ctx, s.Executor)
		if err != nil {
			return err
		}
		for _, i := range ints {
			if i.Command == r.ID {
				h.observeAfter(ctx, Event{Type: InterruptAcked, Executor: s.Executor, Generation: s.Generation,
					Kind: i.Kind, Command: i.Command, Delivery: i.Delivery, State: Canceled})
				return h.store.deleteInterrupt(ctx, r.ID)
			}
		}
		return nil
	})
	return h.reject(ctx, s, r, err)
}

// checkSession reports ErrStaleSession unless s is the executor's open
// session.
func (h *Hub) checkSession(ctx context.Context, s Session) error {
	e, ok, err := h.store.lockExecutor(ctx, s.Executor, false)
	if err != nil {
		return err
	}
	if !ok || !e.Open || e.Generation != s.Generation {
		return errs.Wrap(staleSession(s.Executor, s.Generation), "crew: connect")
	}
	return nil
}
