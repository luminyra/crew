package crew

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
)

// Kind is a kind of command and its delivery policy. The application
// declares its kinds in [Config.Kinds]; crew turns each into a tide kind
// named "crew:" plus Name.
type Kind struct {
	// Name identifies the kind, such as "shell.exec". Executors receive
	// it with every command.
	Name string
	// Idempotent says that running a command twice is harmless. A command
	// whose executor was lost after acknowledging it is then queued again,
	// up to MaxAttempts executions. A command that is not idempotent moves
	// to the Unknown state instead, where only the application decides
	// what happened (see [Hub.Resolve]). Commands that were delivered but
	// not acknowledged are always delivered again: an executor must
	// acknowledge a command before it starts working on it.
	Idempotent bool
	// MaxAttempts caps the executions of an idempotent command. After the
	// last one is lost, the command fails with the reason "attempts
	// exhausted". Zero means 3. It is ignored for other kinds.
	MaxAttempts int
	// Expiry is how long a command may wait to be started before it
	// expires. Enqueue.Expires overrides it per command. Zero means
	// commands never expire unless Enqueue.Expires says so.
	Expiry time.Duration
	// Requires lists capabilities every command of the kind needs, in
	// addition to Enqueue.Requires.
	Requires []Requirement
}

// State is the state of a command.
type State string

// The states of a command. Succeeded, Failed, Canceled and Expired are
// final: a command in one of them never changes again.
const (
	// Queued commands wait for an executor.
	Queued State = "queued"
	// Delivered commands were handed to an executor session, which has not
	// acknowledged them yet. They return to the queue if it does not
	// acknowledge them within Config.AckTimeout or if the session ends.
	Delivered State = "delivered"
	// Running commands were acknowledged and are being executed under a
	// lease that the session's polls and heartbeats renew.
	Running State = "running"
	// Succeeded and Failed commands have a result.
	Succeeded State = "succeeded"
	Failed    State = "failed"
	// Canceled commands were canceled by the application.
	Canceled State = "canceled"
	// Expired commands were not started before their deadline.
	Expired State = "expired"
	// Unknown commands are commands that are not idempotent whose executor
	// was lost while running them: they may or may not have taken effect.
	// The application resolves them with [Hub.Resolve], or a late result
	// from the executor that ran them does.
	Unknown State = "unknown"
)

// Final reports whether st is a final state.
func (st State) Final() bool {
	switch st {
	case Succeeded, Failed, Canceled, Expired:
		return true
	}
	return false
}

// Event names of the tide specs crew defines.
const (
	evDeliver   = "deliver"   // queued → delivered (signal)
	evRedeliver = "redeliver" // delivered → queued (deadline: ack timeout)
	evRelease   = "release"   // delivered → queued (signal: session ended)
	evAck       = "ack"       // delivered → running (claim)
	evSucceed   = "succeed"   // running → succeeded (leased)
	evFail      = "fail"      // running → failed (leased)
	evRetry     = "retry"     // running → queued (lease expiry, idempotent)
	evExhaust   = "exhaust"   // running → failed (lease expiry, idempotent, last)
	evLose      = "lose"      // running → unknown (lease expiry, not idempotent)
	evRequeue   = "requeue"   // running → queued (signal: session fenced, idempotent)
	evGiveUp    = "giveup"    // running → failed (signal: fenced, attempts exhausted)
	evAbandon   = "abandon"   // running → unknown (signal: fenced, not idempotent)
	evExpire    = "expire"    // queued → expired (deadline)
	evLapse     = "lapse"     // queued → expired (signal: found expired)
	evConfirm   = "confirm"   // unknown → succeeded
	evDeny      = "deny"      // unknown → failed
	evRerun     = "rerun"     // unknown → queued
)

// reasonExhausted is the reason of an idempotent command whose last
// attempt was lost.
const reasonExhausted = "attempts exhausted"

// anyExecutor is the tide subject of commands routed by capability.
const anyExecutor = "*"

// data is a command's tide process data.
type data struct {
	Payload  jsontext.Value `json:"payload,omitempty"`
	Executor string         `json:"executor,omitempty"`
	Requires []Requirement  `json:"requires,omitempty"`
	Expires  time.Time      `json:"expires,omitzero"`
	// Holder, HolderGen and Delivery describe the latest delivery.
	Holder    string `json:"holder,omitempty"`
	HolderGen int64  `json:"holder_generation,omitempty"`
	Delivery  int64  `json:"delivery,omitempty"`
	// ResultID identifies the accepted result, for duplicates.
	ResultID string `json:"result_id,omitempty"`
	Error    *Error `json:"error,omitempty"`
}

// Error is the error an executor reports with a failed result.
type Error struct {
	// Code is a short machine-readable code, such as "exit_status".
	Code string `json:"code,omitempty"`
	// Message is a human-readable description.
	Message string `json:"message,omitempty"`
}

// Command is a command as stored.
type Command struct {
	ID, Kind, Key string
	// Executor is the executor the command was sent to, or empty for a
	// command routed by capability.
	Executor string
	// Requires lists the capabilities the command needs, including its
	// kind's.
	Requires []Requirement
	Payload  jsontext.Value
	State    State
	// Holder is the executor of the latest delivery, and Delivery its
	// number, which increases with every delivery.
	Holder   string
	Delivery int64
	// Attempts counts the executions: deliveries that were acknowledged.
	Attempts int
	// Progress is the last progress reported, Output the result's output
	// and Error the error of a failed result.
	Progress, Output jsontext.Value
	Error            *Error
	// Reason says why the command ended, such as "canceled by user" or
	// "attempts exhausted".
	Reason string
	// Version increases with every change.
	Version int64
	// Expires is when the command expires unless started; zero means never.
	Expires                 time.Time
	Created, Updated, Ended time.Time
}

// Finished reports whether the command is in a final state.
func (c Command) Finished() bool { return c.State.Final() }

func (k *kind) command(p tide.Process[data]) Command {
	return Command{
		ID: p.ID, Kind: k.Name, Key: p.Key, Executor: p.Data.Executor, Requires: p.Data.Requires,
		Payload: compact(p.Data.Payload), State: State(p.State), Holder: p.Data.Holder, Delivery: p.Data.Delivery,
		Attempts: p.Attempts, Progress: compact(p.Progress), Output: compact(p.Result),
		Error: p.Data.Error, Reason: p.Reason, Version: p.Version, Expires: p.Data.Expires,
		Created: p.Created, Updated: p.Updated, Ended: p.Ended,
	}
}

// compact returns JSON without insignificant whitespace, which stores such
// as PostgreSQL's JSONB add, or nil for no value.
func compact(b []byte) jsontext.Value {
	if len(b) == 0 {
		return nil
	}
	v := jsontext.Value(bytes.Clone(b))
	if v.Compact() != nil {
		return jsontext.Value(b)
	}
	return v
}

// kind is a registered command kind.
type kind struct {
	Kind
	t *tide.Kind[data]
}

func (k Kind) validate() error {
	switch {
	case k.Name == "":
		return invalid("kind without a name")
	case k.MaxAttempts < 0:
		return invalid("kind %q: negative MaxAttempts", k.Name)
	case k.Expiry < 0:
		return invalid("kind %q: negative Expiry", k.Name)
	}
	for _, r := range k.Requires {
		if r.Name == "" {
			return invalid("kind %q: requirement without a name", k.Name)
		}
	}
	return nil
}

func (k Kind) attempts() int {
	if k.MaxAttempts == 0 {
		return 3
	}
	return k.MaxAttempts
}

// spec returns the tide spec of the kind.
func (h *Hub) spec(k Kind) tide.Spec[data] {
	st := func(s ...State) []tide.State {
		out := make([]tide.State, len(s))
		for i, x := range s {
			out[i] = tide.State(x)
		}
		return out
	}
	events := []tide.Event{
		{Name: evDeliver, From: st(Queued), To: tide.State(Delivered)},
		{Name: evRedeliver, From: st(Delivered), To: tide.State(Queued), On: tide.Deadline},
		{Name: evRelease, From: st(Delivered), To: tide.State(Queued)},
		{Name: evAck, From: st(Delivered), To: tide.State(Running), Claim: true},
		{Name: evSucceed, From: st(Running), To: tide.State(Succeeded), Leased: true},
		{Name: evFail, From: st(Running), To: tide.State(Failed), Leased: true},
		{Name: evExpire, From: st(Queued), To: tide.State(Expired), On: tide.Deadline},
		{Name: evLapse, From: st(Queued), To: tide.State(Expired)},
		{Name: evConfirm, From: st(Unknown), To: tide.State(Succeeded)},
		{Name: evDeny, From: st(Unknown), To: tide.State(Failed)},
		{Name: evRerun, From: st(Unknown), To: tide.State(Queued)},
	}
	if k.Idempotent {
		events = append(events,
			tide.Event{Name: evRetry, From: st(Running), To: tide.State(Queued), On: tide.LeaseExpiry, MaxAttempts: k.attempts()},
			tide.Event{Name: evExhaust, From: st(Running), To: tide.State(Failed), On: tide.LeaseExpiry},
			tide.Event{Name: evRequeue, From: st(Running), To: tide.State(Queued)},
			tide.Event{Name: evGiveUp, From: st(Running), To: tide.State(Failed)},
		)
	} else {
		events = append(events,
			tide.Event{Name: evLose, From: st(Running), To: tide.State(Unknown), On: tide.LeaseExpiry},
			tide.Event{Name: evAbandon, From: st(Running), To: tide.State(Unknown)},
		)
	}
	timeouts := map[tide.State]time.Duration{tide.State(Delivered): h.cfg.AckTimeout}
	if k.Expiry > 0 {
		timeouts[tide.State(Queued)] = k.Expiry
	}
	return tide.Spec[data]{
		Kind:      "crew:" + k.Name,
		States:    st(Queued, Delivered, Running, Succeeded, Failed, Canceled, Expired, Unknown),
		Initial:   tide.State(Queued),
		Final:     st(Succeeded, Failed, Canceled, Expired),
		Reconcile: st(Unknown),
		Canceled:  tide.State(Canceled),
		Events:    events,
		Timeouts:  timeouts,
		OnEnter: func(ctx context.Context, p tide.Process[data]) ([]dove.Message, error) {
			return h.entered(ctx, k, p)
		},
	}
}

// Notice is the payload of the message staged on Config.Topic when a
// command finishes or becomes Unknown, encoded as JSON. It is staged in the
// transition's transaction, so the application learns every outcome
// exactly once per transition, even across crashes; consumers should still
// deduplicate by ID and Version, as the relay may deliver a message twice.
type Notice struct {
	ID       string         `json:"id"`
	Kind     string         `json:"kind"`
	Key      string         `json:"key"`
	State    State          `json:"state"`
	Version  int64          `json:"version"`
	Executor string         `json:"executor,omitempty"`
	Delivery int64          `json:"delivery,omitempty"`
	Attempts int            `json:"attempts"`
	Output   jsontext.Value `json:"output,omitempty"`
	Error    *Error         `json:"error,omitempty"`
	Reason   string         `json:"reason,omitempty"`
	Time     time.Time      `json:"time"`
}

// entered keeps crew's hold and interrupt rows in step with the command's
// state, inside the transition's transaction, and stages the notice.
func (h *Hub) entered(ctx context.Context, k Kind, p tide.Process[data]) ([]dove.Message, error) {
	st := State(p.State)
	switch st {
	case Delivered:
		if err := h.store.putHold(ctx, hold{
			Command: p.ID, Kind: k.Name, Executor: p.Data.Holder, Generation: p.Data.HolderGen,
			Delivery: p.Data.Delivery, State: Delivered, Since: p.Updated,
		}); err != nil {
			return nil, err
		}
	case Running:
		hd, ok, err := h.store.hold(ctx, p.ID)
		if err != nil {
			return nil, err
		}
		if !ok {
			hd = hold{Command: p.ID, Kind: k.Name, Executor: p.Data.Holder, Generation: p.Data.HolderGen, Delivery: p.Data.Delivery}
		}
		hd.State, hd.Since = Running, p.Updated
		if err := h.store.putHold(ctx, hd); err != nil {
			return nil, err
		}
	default:
		hd, ok, err := h.store.deleteHold(ctx, p.ID)
		if err != nil {
			return nil, err
		}
		if ok && st == Canceled {
			if err := h.store.putInterrupt(ctx, interrupt{
				Command: p.ID, Kind: k.Name, Executor: hd.Executor, Generation: hd.Generation,
				Delivery: hd.Delivery, Reason: p.Reason, Requested: p.Updated,
			}); err != nil {
				return nil, err
			}
		}
		if st == Queued || st == Canceled {
			h.store.afterCommit(ctx, h.wake)
		}
	}
	if h.cfg.Topic == "" || (!st.Final() && st != Unknown) {
		return nil, nil
	}
	body, err := json.Marshal(Notice{
		ID: p.ID, Kind: k.Name, Key: p.Key, State: st, Version: p.Version, Executor: p.Data.Holder,
		Delivery: p.Data.Delivery, Attempts: p.Attempts, Output: compact(p.Result),
		Error: p.Data.Error, Reason: p.Reason, Time: p.Updated,
	})
	if err != nil {
		return nil, err
	}
	return []dove.Message{{Topic: h.cfg.Topic, Key: p.ID, Payload: body,
		Headers: map[string]string{"Crew-Kind": k.Name, "Crew-State": string(st)}}}, nil
}
