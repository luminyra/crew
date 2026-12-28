package crew

import (
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"time"
)

// The wire protocol's JSON shapes, shared by the HTTP handler, the
// WebSocket session and the Worker. The README documents them.

// HeaderGeneration carries the session generation on every request but
// the one that opens the session.
const HeaderGeneration = "Crew-Generation"

type wireOpen struct {
	Capabilities []Capability   `json:"capabilities,omitempty"`
	Info         jsontext.Value `json:"info,omitempty"`
	Resume       []Ref          `json:"resume,omitempty"`
}

type wireOpened struct {
	Generation         int64 `json:"generation"`
	Fenced             int64 `json:"fenced,omitempty"`
	Resumed            []Ref `json:"resumed"`
	Gone               []Ref `json:"gone"`
	LeaseTTLMS         int64 `json:"lease_ttl_ms"`
	HeartbeatTimeoutMS int64 `json:"heartbeat_timeout_ms"`
	MaxPollWaitMS      int64 `json:"max_poll_wait_ms"`
}

type wirePoll struct {
	Max    int   `json:"max"`
	WaitMS int64 `json:"wait_ms"`
}

type wireCommand struct {
	Kind     string         `json:"kind"`
	ID       string         `json:"id"`
	Key      string         `json:"key,omitempty"`
	Delivery int64          `json:"delivery"`
	Attempt  int            `json:"attempt"`
	Payload  jsontext.Value `json:"payload,omitempty"`
	Expires  time.Time      `json:"expires,omitzero"`
}

type wireInterrupt struct {
	Kind     string `json:"kind"`
	ID       string `json:"id"`
	Delivery int64  `json:"delivery"`
	Reason   string `json:"reason,omitempty"`
}

type wireBatch struct {
	Commands   []wireCommand   `json:"commands"`
	Interrupts []wireInterrupt `json:"interrupts"`
	Draining   bool            `json:"draining"`
}

type wireProgress struct {
	Ref
	Progress jsontext.Value `json:"progress"`
}

// PendingResult is a finished handler's wire result. Its delivery and
// result ID never change, even after a restart.
type PendingResult struct {
	Ref
	ResultID string         `json:"result_id"`
	State    State          `json:"state"`
	Output   jsontext.Value `json:"output,omitempty"`
	Error    *Error         `json:"error,omitempty"`
}

type wireDuplicate struct {
	Duplicate bool `json:"duplicate"`
}

type wireStatus struct {
	Draining bool `json:"draining"`
}

type wireClose struct {
	Leaving string `json:"leaving,omitempty"`
}

type wireError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	State   State  `json:"state,omitempty"`
}

type wireErrorBody struct {
	Error wireError `json:"error"`
}

// Wire error codes.
const (
	CodeStaleSession    = "stale_session"
	CodeStaleDelivery   = "stale_delivery"
	CodeFinished        = "finished"
	CodeNotFound        = "not_found"
	CodeInvalid         = "invalid"
	CodeUnauthenticated = "unauthenticated"
	CodeInternal        = "internal"
)

// wireErr maps an error to its status and wire error.
func wireErr(err error) (int, wireError) {
	var st State
	if s, ok := FinishedState(err); ok {
		st = s
	}
	switch {
	case errors.Is(err, ErrStaleSession):
		return http.StatusConflict, wireError{Code: CodeStaleSession, Message: "the session was replaced or closed; open a new one"}
	case errors.Is(err, ErrStaleDelivery):
		return http.StatusConflict, wireError{Code: CodeStaleDelivery, Message: "the session does not hold this command under this delivery"}
	case errors.Is(err, ErrFinished):
		return http.StatusConflict, wireError{Code: CodeFinished, Message: "the command has already finished", State: st}
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound, wireError{Code: CodeNotFound, Message: "no such command"}
	case errors.Is(err, ErrInvalid):
		return http.StatusBadRequest, wireError{Code: CodeInvalid, Message: err.Error()}
	case errors.Is(err, ErrUnauthenticated):
		return http.StatusUnauthorized, wireError{Code: CodeUnauthenticated, Message: "no executor identity"}
	}
	return http.StatusInternalServerError, wireError{Code: CodeInternal, Message: "internal error"}
}

// codeStatus returns the HTTP status that goes with a wire error code, for
// errors that arrive over a WebSocket without one.
func codeStatus(code string) int {
	switch code {
	case CodeStaleSession, CodeStaleDelivery, CodeFinished:
		return http.StatusConflict
	case CodeNotFound:
		return http.StatusNotFound
	case CodeInvalid:
		return http.StatusBadRequest
	case CodeUnauthenticated:
		return http.StatusUnauthorized
	}
	return http.StatusInternalServerError
}

// errFromWire turns a wire error back into crew's errors, for the Worker.
func errFromWire(status int, e wireError) error {
	var base error
	switch e.Code {
	case CodeStaleSession:
		base = ErrStaleSession
	case CodeStaleDelivery:
		base = ErrStaleDelivery
	case CodeFinished:
		return &StateError{State: e.State, err: &remoteError{status: status, code: e.Code, msg: e.Message, base: ErrFinished}}
	case CodeNotFound:
		base = ErrNotFound
	case CodeInvalid:
		base = ErrInvalid
	case CodeUnauthenticated:
		base = ErrUnauthenticated
	}
	return &remoteError{status: status, code: e.Code, msg: e.Message, base: base}
}

// remoteError is an error answered by the hub.
type remoteError struct {
	status int
	code   string
	msg    string
	base   error
}

func (e *remoteError) Error() string {
	return "crew: hub answered " + http.StatusText(e.status) + " (" + e.code + "): " + e.msg
}

func (e *remoteError) Unwrap() error { return e.base }

// HTTPStatus returns the status the hub answered.
func (e *remoteError) HTTPStatus() int { return e.status }

func toWireBatch(b Batch) wireBatch {
	out := wireBatch{Commands: []wireCommand{}, Interrupts: []wireInterrupt{}, Draining: b.Draining}
	for _, a := range b.Commands {
		out.Commands = append(out.Commands, wireCommand{Kind: a.Kind, ID: a.ID, Key: a.Key, Delivery: a.Delivery,
			Attempt: a.Attempt, Payload: a.Payload, Expires: a.Expires})
	}
	for _, i := range b.Interrupts {
		out.Interrupts = append(out.Interrupts, wireInterrupt{Kind: i.Kind, ID: i.ID, Delivery: i.Delivery, Reason: i.Reason})
	}
	return out
}

func toWireOpened(o Opened) wireOpened {
	return wireOpened{
		Generation: o.Session.Generation, Fenced: o.Fenced, Resumed: nonNil(o.Resumed), Gone: nonNil(o.Gone),
		LeaseTTLMS: o.LeaseTTL.Milliseconds(), HeartbeatTimeoutMS: o.HeartbeatTimeout.Milliseconds(),
		MaxPollWaitMS: o.MaxPollWait.Milliseconds(),
	}
}

func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
