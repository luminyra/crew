package crew

import (
	"errors"

	"github.com/luminyra/errs"
	"github.com/luminyra/tide"
)

// Errors returned by this package. Compare them with [errors.Is]; returned
// errors wrap them with details. Every error carries an errs.Code, such as
// CREW_STALE_SESSION, and the HTTP handler maps each one to a status and a
// wire code, listed in the README.
var (
	// ErrStaleSession reports a request from a session that is no longer
	// the executor's current one: a newer session fenced it, or it was
	// closed. The executor must open a new session.
	ErrStaleSession = errs.Sentinel("crew: stale session", errs.Code.Attr("CREW_STALE_SESSION"))

	// ErrStaleDelivery reports a request about a command that the session
	// does not hold under that delivery number: it was returned to the
	// queue, delivered again, or never delivered to this session. The
	// executor must stop working on it and drop its result.
	ErrStaleDelivery = errs.Sentinel("crew: stale delivery", errs.Code.Attr("CREW_STALE_DELIVERY"))

	// ErrFinished reports a request about a command that already ended
	// with another outcome, such as a result after the command was
	// canceled. The command never changes again.
	ErrFinished = errs.Sentinel("crew: command has finished", errs.Code.Attr("CREW_FINISHED"))

	// ErrDuplicate reports an Enqueue whose key a command of the kind
	// already has. The existing command is returned; treat it as success.
	ErrDuplicate = errs.Sentinel("crew: command already enqueued", errs.Code.Attr("CREW_DUPLICATE"))

	// ErrNotFound reports an unknown command or executor.
	ErrNotFound = errs.Sentinel("crew: not found", errs.Code.Attr("CREW_NOT_FOUND"))

	// ErrInvalid reports an invalid configuration, kind, argument or
	// request body.
	ErrInvalid = errs.Sentinel("crew: invalid input", errs.Code.Attr("CREW_INVALID"))

	// ErrUnauthenticated reports a request without an executor identity.
	ErrUnauthenticated = errs.Sentinel("crew: unauthenticated", errs.Code.Attr("CREW_UNAUTHENTICATED"))

	// ErrInterrupted is the cause of a [Job]'s context when the backend
	// canceled the command.
	ErrInterrupted = errs.Sentinel("crew: command interrupted", errs.Code.Attr("CREW_INTERRUPTED"))
)

func invalid(format string, args ...any) error {
	return errs.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// StateError is returned, wrapping ErrFinished, when a command has already
// ended; State says how.
type StateError struct {
	State State
	err   error
}

func (e *StateError) Error() string { return e.err.Error() + " (" + string(e.State) + ")" }
func (e *StateError) Unwrap() error { return e.err }

func finished(st State, id string) error {
	return &StateError{State: st, err: errs.Errorf("%w: command %s", ErrFinished, id)}
}

// FinishedState returns the state carried by an ErrFinished error.
func FinishedState(err error) (State, bool) {
	if e, ok := errors.AsType[*StateError](err); ok {
		return e.State, true
	}
	return "", false
}

func staleSession(executor string, gen int64) error {
	return errs.Errorf("%w: executor %s generation %d", ErrStaleSession, executor, gen)
}

func staleDelivery(id string, delivery int64) error {
	return errs.Errorf("%w: command %s delivery %d", ErrStaleDelivery, id, delivery)
}

func notFound(what, id string) error {
	return errs.Errorf("%w: %s %s", ErrNotFound, what, id)
}

// fromTide maps a tide refusal to crew's errors.
func fromTide(err error, st State, id string, delivery int64) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, tide.ErrNotFound):
		return notFound("command", id)
	case errors.Is(err, tide.ErrFinished):
		return finished(st, id)
	case errors.Is(err, tide.ErrStaleLease), errors.Is(err, tide.ErrTransition),
		errors.Is(err, tide.ErrConflict), errors.Is(err, tide.ErrLeased):
		return staleDelivery(id, delivery)
	case errors.Is(err, tide.ErrInvalid):
		return errs.Errorf("%w: %v", ErrInvalid, err)
	}
	return err
}
