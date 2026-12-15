package crew

import (
	"cmp"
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
		holds, err := h.store.holds(ctx, executorID)
		if err != nil {
			return err
		}
		for _, hd := range holds {
			r, ok := resume[hd.Command]
			if ok && r.Delivery == hd.Delivery {
				moved, err := h.transfer(ctx, hd, e.Generation)
				if err != nil {
					return err
				}
				if moved {
					out.Resumed = append(out.Resumed, r)
					delete(resume, hd.Command)
					continue
				}
			}
			if err := h.release(ctx, hd, "session fenced"); err != nil {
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
		h.store.afterCommit(ctx, h.wake)
		return nil
	})
	if err != nil {
		return Opened{}, err
	}
	return out, nil
}

// transfer moves a hold to a new generation of its session and renews the
// lease of a running command. It reports false when the command is no
// longer held as recorded.
func (h *Hub) transfer(ctx context.Context, hd hold, gen int64) (bool, error) {
	k := h.kinds[hd.Kind]
	if k == nil {
		return false, nil
	}
	p, err := k.t.Get(ctx, hd.Command)
	if err != nil {
		return false, fromTide(err, "", hd.Command, hd.Delivery)
	}
	if p.Data.Delivery != hd.Delivery {
		return false, nil
	}
	if State(p.State) == Running {
		if _, err := k.t.Heartbeat(ctx, p.ID, p.Lease, h.cfg.LeaseTTL); err != nil {
			return false, nil
		}
	}
	hd.Generation = gen
	return true, h.store.putHold(ctx, hd)
}

// release returns a command that a session held, because the session
// ended without it, per the kind's policy.
func (h *Hub) release(ctx context.Context, hd hold, reason string) error {
	k := h.kinds[hd.Kind]
	if k == nil {
		_, _, err := h.store.deleteHold(ctx, hd.Command)
		return err
	}
	p, err := k.t.Get(ctx, hd.Command)
	if errors.Is(err, tide.ErrNotFound) {
		_, _, err = h.store.deleteHold(ctx, hd.Command)
		return err
	}
	if err != nil {
		return err
	}
	c := tide.Change[data]{Version: p.Version, Reason: reason}
	var event string
	switch State(p.State) {
	case Delivered:
		event, c.Deadline = evRelease, h.requeueDeadline(k, p)
	case Running:
		switch {
		case k.Idempotent && p.Attempts < k.attempts():
			event, c.Deadline = evRequeue, h.requeueDeadline(k, p)
		case k.Idempotent:
			event, c.Reason = evGiveUp, reasonExhausted
		default:
			event = evAbandon
		}
	default:
		// Out of step with the command: drop the hold.
		_, _, err := h.store.deleteHold(ctx, hd.Command)
		return err
	}
	if _, err := k.t.Fire(ctx, p.ID, event, c); err != nil {
		return err
	}
	h.observeAfter(ctx, Event{Type: CommandReleased, Executor: hd.Executor, Generation: hd.Generation,
		Kind: k.Name, Command: p.ID, Delivery: hd.Delivery, State: State(p.State)})
	return nil
}

// requeueDeadline is the deadline of a command returning to the queue: its
// start deadline until it first ran, and then a fresh Expiry window, as
// the sweeper gives it.
func (h *Hub) requeueDeadline(k *kind, p tide.Process[data]) time.Time {
	if p.Attempts == 0 {
		return p.Data.Expires
	}
	if k.Expiry > 0 {
		return h.now().Add(k.Expiry)
	}
	return time.Time{}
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
		holds, err := h.store.holds(ctx, s.Executor)
		if err != nil {
			return err
		}
		for _, hd := range holds {
			if hd.State == Delivered && hd.Generation == s.Generation {
				if err := h.release(ctx, hd, "session closed"); err != nil {
					return err
				}
			}
		}
		h.observeAfter(ctx, Event{Type: SessionClosed, Executor: s.Executor, Generation: s.Generation})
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
	holds, err := h.store.holds(ctx, s.Executor)
	if err != nil {
		return err
	}
	for _, hd := range holds {
		k := h.kinds[hd.Kind]
		if k == nil || hd.State != Running || hd.Generation != s.Generation {
			continue
		}
		p, err := k.t.Get(ctx, hd.Command)
		if err != nil || State(p.State) != Running || p.Lease.Expires.Sub(now) > h.cfg.LeaseTTL/2 {
			continue
		}
		if _, err := k.t.Heartbeat(ctx, p.ID, p.Lease, h.cfg.LeaseTTL); err != nil && !errors.Is(err, tide.ErrStaleLease) {
			return err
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
	for {
		signal := h.waiter()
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
			if i.Generation == s.Generation {
				b.Interrupts = append(b.Interrupts, Interrupt{Kind: i.Kind, ID: i.Command, Delivery: i.Delivery, Reason: i.Reason})
			}
		}
		holds, err := h.store.holds(ctx, s.Executor)
		if err != nil {
			return err
		}
		pending := 0
		for _, hd := range holds {
			k := h.kinds[hd.Kind]
			if k == nil || hd.State != Delivered || hd.Generation != s.Generation {
				continue
			}
			pending++
			if len(b.Commands) >= h.cfg.MaxBatch {
				continue
			}
			p, err := k.t.Get(ctx, hd.Command)
			if err != nil || State(p.State) != Delivered {
				continue
			}
			b.Commands = append(b.Commands, assignment(k, p))
		}
		want := min(max, h.cfg.MaxBatch) - pending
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
	a := Assignment{Kind: k.Name, ID: p.ID, Key: p.Key, Delivery: p.Data.Delivery, Attempt: p.Attempts + 1,
		Payload: compact(p.Data.Payload)}
	if p.Attempts == 0 {
		a.Expires = p.Data.Expires
	}
	return a
}

// candidate is a queued command an executor may take.
type candidate struct {
	k *kind
	p tide.Process[data]
}

// deliver delivers up to want queued commands to the executor's session,
// oldest first: those sent to it and those whose requirements its
// capabilities meet.
func (h *Hub) deliver(ctx context.Context, e executor, want int) ([]Assignment, error) {
	now := h.now()
	var found []candidate
	for _, k := range h.order {
		for _, subject := range []string{e.ID, anyExecutor} {
			c, err := h.scan(ctx, k, subject, e.Capabilities, want, now)
			if err != nil {
				return nil, err
			}
			found = append(found, c...)
		}
	}
	slices.SortFunc(found, func(a, b candidate) int { return cmp.Compare(a.p.ID, b.p.ID) })
	var out []Assignment
	for _, c := range found {
		if len(out) == want {
			break
		}
		p, err := c.k.t.Fire(ctx, c.p.ID, evDeliver, tide.Change[data]{
			Version: c.p.Version,
			Update: func(d *data) error {
				d.Holder, d.HolderGen, d.Delivery = e.ID, e.Generation, d.Delivery+1
				return nil
			},
		})
		if err != nil {
			if errors.Is(err, tide.ErrConflict) || errors.Is(err, tide.ErrTransition) ||
				errors.Is(err, tide.ErrDuplicate) || errors.Is(err, tide.ErrFinished) {
				continue // another session or event got there first
			}
			return out, err
		}
		out = append(out, assignment(c.k, p))
	}
	return out, nil
}

// scan lists queued commands of a kind for subject that caps can run, up
// to want, examining at most Config.ScanLimit. It expires commands found
// past their deadline.
func (h *Hub) scan(ctx context.Context, k *kind, subject string, caps []Capability, want int, now time.Time) ([]candidate, error) {
	var out []candidate
	q := tide.Query{States: []tide.State{tide.State(Queued)}, Subject: subject, Limit: min(100, h.cfg.ScanLimit)}
	seen := 0
	for seen < h.cfg.ScanLimit {
		page, err := k.t.List(ctx, q)
		if err != nil {
			return nil, err
		}
		for _, p := range page.Items {
			seen++
			if p.Attempts == 0 && !p.Data.Expires.IsZero() && !now.Before(p.Data.Expires) {
				if _, err := k.t.Fire(ctx, p.ID, evLapse, tide.Change[data]{Version: p.Version, Reason: "expired"}); err != nil &&
					!errors.Is(err, tide.ErrConflict) && !errors.Is(err, tide.ErrTransition) &&
					!errors.Is(err, tide.ErrFinished) && !errors.Is(err, tide.ErrDuplicate) {
					return nil, err
				}
				continue
			}
			if meets(caps, p.Data.Requires) {
				out = append(out, candidate{k, p})
				if len(out) == want {
					return out, nil
				}
			}
		}
		if page.Next == "" {
			break
		}
		q.After = page.Next
	}
	return out, nil
}

// locate reads the command a request names and checks that the session
// holds it under the delivery. A command that ended returns ErrFinished.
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
	hd, ok, err := h.store.hold(ctx, r.ID)
	if err != nil {
		return nil, p, err
	}
	if !ok || hd.Executor != s.Executor || hd.Generation != s.Generation || hd.Delivery != r.Delivery ||
		p.Data.Delivery != r.Delivery {
		return k, p, staleDelivery(r.ID, r.Delivery)
	}
	return k, p, nil
}

// claim acknowledges a delivered command for the session, and returns the
// running command.
func (h *Hub) claim(ctx context.Context, k *kind, p tide.Process[data], s Session) (tide.Process[data], bool, error) {
	if State(p.State) == Running {
		return p, true, nil
	}
	q, err := k.t.Claim(ctx, p.ID, evAck, s.Executor, h.cfg.LeaseTTL)
	if errors.Is(err, tide.ErrDuplicate) {
		return q, true, nil
	}
	if err != nil {
		return q, false, fromTide(err, State(q.State), p.ID, p.Data.Delivery)
	}
	h.observeAfter(ctx, Event{Type: CommandAcked, Executor: s.Executor, Generation: s.Generation, Kind: k.Name,
		Command: p.ID, Delivery: p.Data.Delivery, State: Running})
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
		mine := p.Data.Holder == s.Executor && p.Data.Delivery == r.Delivery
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
			_, err := k.t.Fire(ctx, p.ID, event, c)
			return fromTide(err, State(p.State), p.ID, r.Delivery)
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
