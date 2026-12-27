package crew

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans/ws"
)

// Handler runs a command on the executor and returns its output, which is
// encoded as JSON, or an error, which fails the command. Return an
// [*Error] to choose the error code; other errors use their errs.Code, or
// "error". The context is canceled with cause [ErrInterrupted] when the
// backend cancels the command, and when the worker stops before the
// command finished.
type Handler func(ctx context.Context, job *Job) (output any, err error)

// Error makes an *Error usable as a Go error, so a Handler can return one.
func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Job is a command running on a [Worker].
type Job struct {
	Kind, ID, Key string
	// Delivery is the delivery number, and Attempt the number of this
	// execution, starting at 1.
	Delivery int64
	Attempt  int
	Payload  jsontext.Value
	// Expires is the command's start deadline; zero means none.
	Expires time.Time

	r *run
}

// Decode decodes the payload into v.
func (j *Job) Decode(v any) error {
	if len(j.Payload) == 0 {
		return invalid("command %s has no payload", j.ID)
	}
	if err := json.Unmarshal(j.Payload, v); err != nil {
		return invalid("decode payload of %s: %v", j.ID, err)
	}
	return nil
}

// Progress reports progress, encoded as JSON; the latest report replaces
// the previous one.
func (j *Job) Progress(ctx context.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return invalid("encode progress: %v", err)
	}
	l, _ := j.r.current()
	if l == nil {
		return staleSession(j.r.w.ExecutorHint, 0)
	}
	return l.call(ctx, opProgress, wireProgress{Ref: j.ref(), Progress: b}, nil)
}

func (j *Job) ref() Ref { return Ref{Kind: j.Kind, ID: j.ID, Delivery: j.Delivery} }

// Worker is the executor side of the protocol for Go programs: it opens a
// session, polls for commands, acknowledges and runs them with Handler,
// reports results, renews its session, reconnects with backoff and drains
// gracefully. Configure it, then call Run.
type Worker struct {
	// URL is the base URL the hub's handler is mounted at, such as
	// "https://api.example.com/crew".
	URL string
	// Client sends the HTTP requests. Nil uses http.DefaultClient. Its
	// transport may add credentials, or set Header.
	Client *http.Client
	// Header is added to every request, such as an Authorization header
	// with the executor's API key.
	Header http.Header
	// Handler runs the commands.
	Handler Handler
	// Capabilities and Info are announced with every new session.
	Capabilities []Capability
	Info         any
	// Concurrency is how many commands run at once. Zero means 1.
	Concurrency int
	// WebSocket uses the WebSocket mode, in which the hub pushes commands
	// and interrupts, instead of HTTP long polling.
	WebSocket bool
	// Dialer opens WebSocket connections. Nil uses a ws.Dialer with
	// Header.
	Dialer *ws.Dialer
	// PollWait is how long a poll waits for work. Zero means the hub's
	// MaxPollWait.
	PollWait time.Duration
	// Backoff spaces reconnection attempts and retries of failed requests;
	// only its delays are used. The zero value starts at 100 milliseconds
	// and doubles up to 30 seconds.
	Backoff resil.Retry
	// DrainTimeout is how long Run waits for running commands after its
	// context is canceled, before it abandons them: it then cancels their
	// contexts and waits up to DrainTimeout again, at most 5 seconds, for
	// the handlers to return. Run returns even if a handler ignores its
	// context. Zero means 30 seconds.
	DrainTimeout time.Duration
	// Logger receives connection failures. Nil uses slog.Default().
	Logger *slog.Logger
	// ExecutorHint names the executor in errors and logs. The hub knows
	// the executor from the request's credentials, not from this.
	ExecutorHint string
	// OnSession, when set, is called with each new session's generation.
	OnSession func(generation int64)
}

// errLinkDown reports a lost connection.
var errLinkDown = errs.Sentinel("crew: connection lost")

// Run serves commands until ctx is canceled, then drains: it tells the hub
// to stop delivering, waits up to DrainTimeout for running commands and
// their results, closes the session and returns nil. It returns an error
// at once for a configuration the hub rejects, such as missing
// credentials.
func (w *Worker) Run(ctx context.Context) error {
	if w.Handler == nil || w.URL == "" {
		return invalid("worker needs a URL and a Handler")
	}
	if w.Concurrency < 0 {
		return invalid("negative Concurrency")
	}
	r := &run{w: w, jobs: map[string]*jobState{}, changed: make(chan struct{}), log: w.Logger}
	if r.log == nil {
		r.log = slog.Default()
	}
	life, stopLife := context.WithCancel(context.WithoutCancel(ctx))
	defer stopLife()
	r.jobsCtx, r.stopJobs = context.WithCancelCause(context.WithoutCancel(ctx))
	defer r.stopJobs(nil)
	timeout := w.DrainTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	grace := min(timeout, 5*time.Second)
	errc := make(chan error, 1)
	go func() { errc <- r.loop(life) }()
	select {
	case err := <-errc:
		r.stopJobs(ErrInterrupted)
		r.awaitJobs(grace)
		return err
	case <-ctx.Done():
	}
	r.drain(life)
	t := time.NewTimer(timeout)
	defer t.Stop()
	for {
		r.mu.Lock()
		idle, changed := len(r.jobs) == 0, r.changed
		r.mu.Unlock()
		if idle {
			break
		}
		select {
		case <-changed:
			continue
		case <-t.C:
		case err := <-errc:
			errc <- err
		}
		break
	}
	r.mu.Lock()
	r.abandoned = true
	r.mu.Unlock()
	r.stopJobs(ErrInterrupted)
	stopLife()
	err := <-errc
	r.awaitJobs(grace)
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	r.closeSession(closeCtx, "stop")
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// awaitJobs waits up to grace for the handlers, whose contexts are
// canceled, to return. A handler that ignores its context is left running
// so that Run can still close the session; its result is dropped.
func (r *run) awaitJobs(grace time.Duration) {
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		r.log.Warn("crew: handlers still running after their context was canceled", slog.Duration("waited", grace))
	}
}

// run is the state of one Worker.Run.
type run struct {
	w   *Worker
	log *slog.Logger

	jobsCtx  context.Context
	stopJobs context.CancelCauseFunc
	wg       sync.WaitGroup

	mu        sync.Mutex
	link      link // nil while disconnected
	gen       int64
	jobs      map[string]*jobState
	changed   chan struct{}      // closed and replaced when link or jobs change
	fullPoll  context.CancelFunc // stops an interrupt-only poll when capacity returns
	draining  bool
	abandoned bool
}

type jobState struct {
	job    *Job
	cancel context.CancelCauseFunc
}

func (r *run) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *run) current() (link, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.link, r.changed
}

// loop keeps a session open until ctx ends.
func (r *run) loop(ctx context.Context) error {
	attempt := 0
	for ctx.Err() == nil {
		served, err := r.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrInvalid) {
			return err
		}
		if served {
			attempt = 0
		}
		attempt++
		r.log.WarnContext(ctx, "crew: session ended, reconnecting", slog.String("executor", r.w.ExecutorHint),
			slog.Any("error", err), slog.Int("attempt", attempt))
		if !r.w.Backoff.Wait(ctx, attempt) {
			return nil
		}
	}
	return nil
}

// session opens a session and polls until it fails. It reports whether
// the session served at least one poll.
func (r *run) session(ctx context.Context) (bool, error) {
	h := &httpLink{w: r.w}
	r.mu.Lock()
	open := wireOpen{Capabilities: r.w.Capabilities}
	for _, j := range r.jobs {
		open.Resume = append(open.Resume, j.job.ref())
	}
	r.mu.Unlock()
	if r.w.Info != nil {
		b, err := json.Marshal(r.w.Info)
		if err != nil {
			return false, invalid("encode info: %v", err)
		}
		open.Info = b
	}
	var opened wireOpened
	if err := h.do(ctx, "sessions", open, &opened); err != nil {
		return false, err
	}
	h.gen = opened.Generation
	var l link = h
	if r.w.WebSocket {
		wl, err := dialWS(ctx, r.w, opened.Generation)
		if err != nil {
			return false, err
		}
		l = wl
	}
	defer l.close()
	r.mu.Lock()
	r.link, r.gen = l, opened.Generation
	for _, g := range opened.Gone {
		if j := r.jobs[g.ID]; j != nil && j.job.Delivery == g.Delivery {
			j.cancel(ErrStaleDelivery)
			delete(r.jobs, g.ID)
		}
	}
	draining := r.draining
	r.notify()
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		if r.link == l {
			r.link = nil
			r.notify()
		}
		r.mu.Unlock()
	}()
	if r.w.OnSession != nil {
		r.w.OnSession(opened.Generation)
	}
	if draining {
		_ = l.call(ctx, opDrain, struct{}{}, nil)
	}
	wait := time.Duration(opened.MaxPollWaitMS) * time.Millisecond
	if r.w.PollWait > 0 {
		wait = min(wait, r.w.PollWait)
	}
	served := false
	for {
		b, err := r.poll(ctx, l, wait)
		if err != nil {
			return served, err
		}
		served = true
		for _, i := range b.Interrupts {
			r.mu.Lock()
			if j := r.jobs[i.ID]; j != nil {
				j.cancel(ErrInterrupted)
			}
			r.mu.Unlock()
			if err := l.call(ctx, opInterruptAck, Ref{Kind: i.Kind, ID: i.ID, Delivery: i.Delivery}, nil); err != nil {
				return served, err
			}
		}
		for _, c := range b.Commands {
			if err := r.accept(ctx, l, c); err != nil {
				return served, err
			}
		}
	}
}

// poll still listens for interrupts at capacity. When a slot opens, ask
// for work immediately instead of waiting for the full long-poll timeout.
func (r *run) poll(ctx context.Context, l link, wait time.Duration) (wireBatch, error) {
	r.mu.Lock()
	free := max(r.w.Concurrency, 1) - len(r.jobs)
	if r.draining {
		r.mu.Unlock()
		return l.poll(ctx, 0, wait)
	}
	if free > 0 {
		r.mu.Unlock()
		return l.poll(ctx, free, wait)
	}
	pollCtx, cancel := context.WithCancel(ctx)
	r.fullPoll = cancel
	r.mu.Unlock()
	b, err := l.poll(pollCtx, 0, wait)
	r.mu.Lock()
	r.fullPoll = nil
	r.mu.Unlock()
	// A canceled HTTP request is reported as a transport failure.
	if pollCtx.Err() != nil && ctx.Err() == nil && (errors.Is(err, context.Canceled) || errors.Is(err, errLinkDown)) {
		err = nil
	}
	cancel()
	return b, err
}

// accept acknowledges a delivered command and starts it, unless it runs
// already.
func (r *run) accept(ctx context.Context, l link, c wireCommand) error {
	r.mu.Lock()
	j := r.jobs[c.ID]
	stopping := r.draining
	r.mu.Unlock()
	if j != nil && j.job.Delivery == c.Delivery {
		return nil
	}
	if stopping {
		return nil // the ack timeout returns it to the queue
	}
	err := l.call(ctx, opAck, Ref{Kind: c.Kind, ID: c.ID, Delivery: c.Delivery}, nil)
	switch {
	case errors.Is(err, ErrFinished), errors.Is(err, ErrStaleDelivery), errors.Is(err, ErrNotFound):
		return nil
	case err != nil:
		return err
	}
	job := &Job{Kind: c.Kind, ID: c.ID, Key: c.Key, Delivery: c.Delivery, Attempt: c.Attempt,
		Payload: c.Payload, Expires: c.Expires, r: r}
	jctx, cancel := context.WithCancelCause(r.jobsCtx)
	r.mu.Lock()
	if old := r.jobs[c.ID]; old != nil {
		old.cancel(ErrStaleDelivery)
	}
	r.jobs[c.ID] = &jobState{job: job, cancel: cancel}
	r.notify()
	r.mu.Unlock()
	r.wg.Go(func() { r.execute(jctx, cancel, job) })
	return nil
}

// execute runs a job and reports its result until the hub has it.
func (r *run) execute(ctx context.Context, cancel context.CancelCauseFunc, job *Job) {
	defer cancel(nil)
	res := wireResult{Ref: job.ref(), ResultID: newResultID(), State: Succeeded}
	out, err := r.call(ctx, job)
	if err != nil {
		res.State = Failed
		res.Error = errorOf(err)
	} else if out != nil {
		b, merr := json.Marshal(out)
		if merr != nil {
			res.State, res.Error = Failed, &Error{Code: "bad_output", Message: merr.Error()}
		} else {
			res.Output = b
		}
	}
	defer r.forget(job)
	for attempt := 1; ; attempt++ {
		r.mu.Lock()
		abandoned := r.abandoned
		r.mu.Unlock()
		if abandoned && errors.Is(context.Cause(ctx), ErrInterrupted) {
			return // the worker stopped: leave the command to the hub's policy
		}
		l, changed := r.current()
		if l == nil {
			select {
			case <-changed:
				continue
			case <-r.jobsCtx.Done():
				return
			}
		}
		err := l.call(r.jobsCtx, opResult, res, nil)
		switch {
		case err == nil:
			return
		case errors.Is(err, ErrFinished), errors.Is(err, ErrStaleDelivery), errors.Is(err, ErrNotFound), errors.Is(err, ErrInvalid):
			r.log.InfoContext(ctx, "crew: result refused", slog.String("command", job.ID), slog.Any("error", err))
			return
		case errors.Is(err, ErrStaleSession):
			select { // wait for the next session
			case <-changed:
			case <-r.jobsCtx.Done():
				return
			}
		default:
			if !r.w.Backoff.Wait(r.jobsCtx, attempt) {
				return
			}
		}
	}
}

// call runs the handler, turning a panic into an error.
func (r *run) call(ctx context.Context, job *Job) (out any, err error) {
	if perr := errs.Recover(func() { out, err = r.w.Handler(ctx, job) }); perr != nil {
		return nil, &Error{Code: "panic", Message: "handler panicked"}
	}
	return out, err
}

func (r *run) forget(job *Job) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j := r.jobs[job.ID]; j != nil && j.job == job {
		delete(r.jobs, job.ID)
		if r.fullPoll != nil {
			r.fullPoll()
		}
		r.notify()
	}
}

func (r *run) drain(ctx context.Context) {
	r.mu.Lock()
	r.draining = true
	l := r.link
	r.notify()
	r.mu.Unlock()
	if l != nil {
		dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = l.call(dctx, opDrain, struct{}{}, nil)
	}
}

func (r *run) closeSession(ctx context.Context, leaving string) {
	r.mu.Lock()
	gen := r.gen
	r.mu.Unlock()
	if gen == 0 {
		return
	}
	l := &httpLink{w: r.w, gen: gen}
	if err := l.call(ctx, opClose, wireClose{Leaving: leaving}, nil); err != nil && !errors.Is(err, ErrStaleSession) {
		r.log.WarnContext(ctx, "crew: closing the session failed", slog.Any("error", err))
	}
}

func errorOf(err error) *Error {
	if e, ok := errors.AsType[*Error](err); ok {
		return e
	}
	code := "error"
	if c, ok := errs.Code.From(err); ok && c != "" {
		code = c
	}
	return &Error{Code: code, Message: err.Error()}
}

func newResultID() string { return rand.Text() }

// link is a connection to the hub for one session.
type link interface {
	poll(ctx context.Context, max int, wait time.Duration) (wireBatch, error)
	call(ctx context.Context, op string, in, out any) error
	close()
}

// httpLink speaks the long-poll protocol.
type httpLink struct {
	w   *Worker
	gen int64
}

func (l *httpLink) poll(ctx context.Context, max int, wait time.Duration) (wireBatch, error) {
	var b wireBatch
	err := l.do(ctx, opPoll, wirePoll{Max: max, WaitMS: wait.Milliseconds()}, &b)
	return b, err
}

func (l *httpLink) call(ctx context.Context, op string, in, out any) error {
	return l.do(ctx, op, in, out)
}

func (l *httpLink) close() {}

func (l *httpLink) do(ctx context.Context, op string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return invalid("encode %s: %v", op, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(l.w.URL, "/")+"/v1/"+op, bytes.NewReader(body))
	if err != nil {
		return invalid("request: %v", err)
	}
	maps.Copy(req.Header, l.w.Header)
	req.Header.Set("Content-Type", "application/json")
	if l.gen != 0 {
		req.Header.Set(HeaderGeneration, strconv.FormatInt(l.gen, 10))
	}
	client := l.w.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return errs.Errorf("%w: %v", errLinkDown, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return errs.Errorf("%w: %v", errLinkDown, err)
	}
	if resp.StatusCode != http.StatusOK {
		var e wireErrorBody
		if json.Unmarshal(raw, &e) != nil || e.Error.Code == "" {
			e.Error = wireError{Code: CodeInternal, Message: http.StatusText(resp.StatusCode)}
		}
		return errFromWire(resp.StatusCode, e.Error)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return errs.Errorf("%w: decode %s response: %v", errLinkDown, op, err)
	}
	return nil
}
