package crew

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/seal/pass"
	"github.com/luminyra/trans/ws"
)

// Identify returns the executor ID of an authenticated request. The hub's
// handler sits behind authentication, such as the quay gateway; Identify
// only reads what it established.
type Identify func(r *http.Request) (string, error)

// SealIdentity reads the executor ID from the github.com/luminyra/seal/pass
// identity in the request context, set by pass.Verifier behind a gateway:
// the executor ID is the identity's subject. When methods are given, the
// identity's AuthMethod must be one of them, such as "api_key".
func SealIdentity(methods ...string) Identify {
	return func(r *http.Request) (string, error) {
		id, ok := pass.FromContext(r.Context())
		if !ok || id.Subject == "" {
			return "", errs.Wrap(ErrUnauthenticated, "crew: no identity in the request context")
		}
		if len(methods) != 0 && !slices.Contains(methods, id.AuthMethod) {
			return "", errs.Errorf("%w: auth method %q", ErrUnauthenticated, id.AuthMethod)
		}
		return id.Subject, nil
	}
}

// HandlerConfig configures [Hub.Handler].
type HandlerConfig struct {
	// Identify returns the executor ID of a request. Nil uses
	// SealIdentity("api_key").
	Identify Identify
	// WebSocket upgrades GET /v1/connect. Pass one and call its Shutdown
	// when the server stops, so that open WebSockets are closed; nil uses
	// a ws.Server of the handler's own.
	WebSocket *ws.Server
	// NoWebSocket disables the WebSocket mode.
	NoWebSocket bool
	// MaxBodyBytes caps request bodies and WebSocket messages. Zero means
	// 1 MiB.
	MaxBodyBytes int64
}

// Handler returns the executor-facing HTTP API: the long-poll endpoints
// under /v1/ and the WebSocket endpoint GET /v1/connect. Mount it under a
// prefix with http.StripPrefix. The README specifies the protocol.
func (h *Hub) Handler(cfg HandlerConfig) http.Handler {
	if cfg.Identify == nil {
		cfg.Identify = SealIdentity("api_key")
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20
	}
	if cfg.WebSocket == nil {
		cfg.WebSocket = &ws.Server{MaxMessageBytes: cfg.MaxBodyBytes}
	}
	hd := &handler{h: h, cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sessions", hd.open)
	for _, op := range []string{opPoll, opAck, opProgress, opResult, opInterruptAck, opHeartbeat, opDrain, opClose} {
		mux.HandleFunc("POST /v1/"+op, func(w http.ResponseWriter, r *http.Request) { hd.call(w, r, op) })
	}
	if !cfg.NoWebSocket {
		mux.HandleFunc("GET /v1/connect", hd.connect)
	}
	return mux
}

// Operations, which are path segments over HTTP and op values over a
// WebSocket.
const (
	opPoll         = "poll"
	opAck          = "ack"
	opProgress     = "progress"
	opResult       = "result"
	opInterruptAck = "interrupt-ack"
	opHeartbeat    = "heartbeat"
	opDrain        = "drain"
	opClose        = "close"
)

type handler struct {
	h   *Hub
	cfg HandlerConfig
}

func (hd *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	status, body := wireErr(err)
	if status == http.StatusInternalServerError && !errors.Is(err, context.Canceled) {
		hd.h.log.ErrorContext(r.Context(), "crew: request failed", slog.String("path", r.URL.Path), slog.Any("error", err))
	}
	writeJSON(w, status, wireErrorBody{Error: body})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, v)
}

func (hd *handler) decode(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, hd.cfg.MaxBodyBytes+1))
	if err != nil {
		return invalid("read body: %v", err)
	}
	if int64(len(body)) > hd.cfg.MaxBodyBytes {
		return invalid("body larger than %d bytes", hd.cfg.MaxBodyBytes)
	}
	if len(body) == 0 {
		body = []byte("{}")
	}
	if err := json.Unmarshal(body, v); err != nil {
		return invalid("decode body: %v", err)
	}
	return nil
}

func (hd *handler) open(w http.ResponseWriter, r *http.Request) {
	id, err := hd.cfg.Identify(r)
	if err != nil {
		hd.fail(w, r, err)
		return
	}
	var in wireOpen
	if err := hd.decode(r, &in); err != nil {
		hd.fail(w, r, err)
		return
	}
	o, err := hd.h.Open(r.Context(), id, Open(in))
	if err != nil {
		hd.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toWireOpened(o))
}

// session reads the executor and the generation of a request.
func (hd *handler) session(r *http.Request) (Session, error) {
	id, err := hd.cfg.Identify(r)
	if err != nil {
		return Session{}, err
	}
	raw := r.Header.Get(HeaderGeneration)
	if raw == "" {
		raw = r.URL.Query().Get("generation")
	}
	gen, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || gen <= 0 {
		return Session{}, invalid("missing or invalid %s header", HeaderGeneration)
	}
	return Session{Executor: id, Generation: gen}, nil
}

func (hd *handler) call(w http.ResponseWriter, r *http.Request, op string) {
	s, err := hd.session(r)
	if err != nil {
		hd.fail(w, r, err)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, hd.cfg.MaxBodyBytes+1))
	if err != nil || int64(len(body)) > hd.cfg.MaxBodyBytes {
		hd.fail(w, r, invalid("body unreadable or larger than %d bytes", hd.cfg.MaxBodyBytes))
		return
	}
	out, err := hd.do(r.Context(), s, op, body)
	if err != nil {
		hd.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// do runs one operation of a session, for HTTP and WebSocket alike.
func (hd *handler) do(ctx context.Context, s Session, op string, body []byte) (any, error) {
	if len(body) == 0 {
		body = []byte("{}")
	}
	decode := func(v any) error {
		if err := json.Unmarshal(body, v); err != nil {
			return invalid("decode body: %v", err)
		}
		return nil
	}
	h := hd.h
	switch op {
	case opPoll:
		var in wirePoll
		if err := decode(&in); err != nil {
			return nil, err
		}
		b, err := h.Poll(ctx, s, in.Max, time.Duration(in.WaitMS)*time.Millisecond)
		if err != nil {
			return nil, err
		}
		return toWireBatch(b), nil
	case opAck:
		var in Ref
		if err := decode(&in); err != nil {
			return nil, err
		}
		dup, err := h.Ack(ctx, s, in)
		return wireDuplicate{Duplicate: dup}, err
	case opProgress:
		var in wireProgress
		if err := decode(&in); err != nil {
			return nil, err
		}
		return struct{}{}, h.Progress(ctx, s, in.Ref, in.Progress)
	case opResult:
		var in wireResult
		if err := decode(&in); err != nil {
			return nil, err
		}
		dup, err := h.Finish(ctx, s, in.Ref, Result{ID: in.ResultID, State: in.State, Output: in.Output, Error: in.Error})
		return wireDuplicate{Duplicate: dup}, err
	case opInterruptAck:
		var in Ref
		if err := decode(&in); err != nil {
			return nil, err
		}
		return struct{}{}, h.AckInterrupt(ctx, s, in)
	case opHeartbeat:
		st, err := h.Heartbeat(ctx, s)
		return wireStatus(st), err
	case opDrain:
		if err := h.DrainSession(ctx, s); err != nil {
			return nil, err
		}
		return wireStatus{Draining: true}, nil
	case opClose:
		var in wireClose
		if err := decode(&in); err != nil {
			return nil, err
		}
		return struct{}{}, h.Close(ctx, s, in.Leaving)
	}
	return nil, invalid("unknown operation %q", op)
}

// WebSocket messages.
type wsIn struct {
	Op   string         `json:"op"`
	Ref  string         `json:"ref,omitempty"`
	Max  int            `json:"max,omitempty"`
	Body jsontext.Value `json:"body,omitempty"`
}

type wsOut struct {
	Op         string          `json:"op"`
	Ref        string          `json:"ref,omitempty"`
	Body       any             `json:"body,omitempty"`
	Error      *wireError      `json:"error,omitempty"`
	Commands   []wireCommand   `json:"commands,omitempty"`
	Interrupts []wireInterrupt `json:"interrupts,omitempty"`
	Draining   *bool           `json:"draining,omitempty"`
}

// WebSocket close codes.
const (
	// CloseStaleSession closes a WebSocket whose session was fenced or
	// closed.
	CloseStaleSession = 4409
)

// connect serves a session over a WebSocket: the hub pushes commands for
// pending pulls and interrupts as soon as they exist, and the executor
// sends the other operations as messages.
func (hd *handler) connect(w http.ResponseWriter, r *http.Request) {
	s, err := hd.session(r)
	if err != nil {
		hd.fail(w, r, err)
		return
	}
	if err := hd.h.checkSession(r.Context(), s); err != nil {
		hd.fail(w, r, err)
		return
	}
	conn, err := hd.cfg.WebSocket.Upgrade(w, r)
	if err != nil {
		return
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	defer cancel()
	(&wsSession{hd: hd, s: s, conn: conn, in: make(chan wsIn, 16)}).run(ctx, cancel)
}

type wsSession struct {
	hd   *handler
	s    Session
	conn *ws.Conn
	in   chan wsIn
}

func (c *wsSession) send(m wsOut) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return c.conn.WriteMessage(ws.Text, b)
}

// read forwards client messages until the connection fails, giving the
// client HeartbeatTimeout between messages.
func (c *wsSession) read(ctx context.Context, cancel context.CancelFunc) {
	defer cancel()
	defer close(c.in)
	for {
		_ = c.conn.SetReadDeadline(time.Now().Add(c.hd.h.cfg.HeartbeatTimeout))
		kind, msg, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		if kind != ws.Text {
			continue
		}
		var m wsIn
		if err := json.Unmarshal(msg, &m); err != nil {
			e := wireError{Code: CodeInvalid, Message: "malformed message"}
			_ = c.send(wsOut{Op: "error", Error: &e})
			continue
		}
		select {
		case c.in <- m:
		case <-ctx.Done():
			return
		}
	}
}

func (c *wsSession) run(ctx context.Context, cancel context.CancelFunc) {
	h := c.hd.h
	go c.read(ctx, cancel)
	pull := -1 // the pending pull's max, or -1
	sent := map[string]bool{}
	var draining *bool
	tick := time.NewTicker(h.cfg.PollInterval)
	defer tick.Stop()
	signal, stop := h.waiter(c.s.Executor)
	defer stop()
	for {
		max := 0
		if pull >= 0 {
			max = pull
		}
		b, err := h.pollOnce(ctx, c.s, max)
		if err != nil {
			status, body := wireErr(err)
			if ctx.Err() == nil {
				_ = c.send(wsOut{Op: "error", Error: &body})
			}
			if body.Code == CodeStaleSession {
				_ = c.conn.WriteClose(CloseStaleSession, "stale session")
			} else if status == http.StatusInternalServerError && ctx.Err() == nil {
				h.log.ErrorContext(ctx, "crew: websocket poll failed", slog.Any("error", err))
				_ = c.conn.WriteClose(1011, "internal error")
			}
			return
		}
		out := wsOut{Op: "batch"}
		wb := toWireBatch(b)
		for _, i := range wb.Interrupts {
			if !sent[i.ID] {
				sent[i.ID] = true
				out.Interrupts = append(out.Interrupts, i)
			}
		}
		if pull >= 0 && len(wb.Commands) > 0 {
			out.Commands = wb.Commands
			pull = -1
		}
		if draining == nil || *draining != b.Draining {
			draining = &b.Draining
			out.Draining = &b.Draining
		}
		if len(out.Commands) > 0 || len(out.Interrupts) > 0 || out.Draining != nil {
			if err := c.send(out); err != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-signal:
		case <-tick.C:
		case m, ok := <-c.in:
			if !ok {
				return
			}
			if !c.handle(ctx, m, &pull, sent) {
				return
			}
			// Handle what else arrived before polling again.
			for more := true; more; {
				select {
				case m, ok := <-c.in:
					if !ok || !c.handle(ctx, m, &pull, sent) {
						return
					}
				default:
					more = false
				}
			}
		}
	}
}

// handle runs one client message and reports whether to go on.
func (c *wsSession) handle(ctx context.Context, m wsIn, pull *int, sent map[string]bool) bool {
	switch m.Op {
	case "pull":
		*pull = max(m.Max, 0)
		return true
	case opPoll:
		e := wireError{Code: CodeInvalid, Message: "use pull over a WebSocket"}
		return c.send(wsOut{Op: "reply", Ref: m.Ref, Error: &e}) == nil
	}
	out, err := c.hd.do(ctx, c.s, m.Op, m.Body)
	reply := wsOut{Op: "reply", Ref: m.Ref, Body: out}
	if err != nil {
		_, body := wireErr(err)
		reply = wsOut{Op: "reply", Ref: m.Ref, Error: &body}
	} else if m.Op == opInterruptAck {
		var r Ref
		_ = json.Unmarshal(m.Body, &r)
		delete(sent, r.ID)
	}
	if c.send(reply) != nil {
		return false
	}
	if m.Op == opClose && err == nil {
		_ = c.conn.WriteClose(1000, "session closed")
		return false
	}
	return true
}
