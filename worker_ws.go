package crew

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans/ws"
)

// wsLink speaks the WebSocket protocol: pulls are answered by pushed
// batches, interrupts arrive at any time, and the other operations are
// messages answered by replies.
type wsLink struct {
	conn *ws.Conn

	mu      sync.Mutex
	next    int
	pending map[string]chan wsReply
	err     error // set when the connection failed
	queue   []wireBatch
	ready   chan struct{} // signaled when queue grows
	done    chan struct{}
}

type wsReply struct {
	Op         string          `json:"op"`
	Ref        string          `json:"ref,omitempty"`
	Body       jsontext.Value  `json:"body,omitempty"`
	Error      *wireError      `json:"error,omitempty"`
	Commands   []wireCommand   `json:"commands,omitempty"`
	Interrupts []wireInterrupt `json:"interrupts,omitempty"`
	Draining   *bool           `json:"draining,omitempty"`
}

func dialWS(ctx context.Context, w *Worker, gen int64) (*wsLink, error) {
	u := strings.TrimSuffix(w.URL, "/") + "/v1/connect"
	switch {
	case strings.HasPrefix(u, "https://"):
		u = "wss://" + strings.TrimPrefix(u, "https://")
	case strings.HasPrefix(u, "http://"):
		u = "ws://" + strings.TrimPrefix(u, "http://")
	}
	d := ws.Dialer{}
	if w.Dialer != nil {
		d = *w.Dialer
	}
	d.Header = http.Header{}
	maps.Copy(d.Header, w.Header)
	if w.Dialer != nil {
		maps.Copy(d.Header, w.Dialer.Header)
	}
	d.Header.Set(HeaderGeneration, strconv.FormatInt(gen, 10))
	conn, resp, err := d.Dial(ctx, u)
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			var e wireErrorBody
			if resp.Body != nil {
				_ = json.UnmarshalRead(resp.Body, &e)
			}
			if e.Error.Code != "" {
				return nil, errFromWire(resp.StatusCode, e.Error)
			}
		}
		return nil, errs.Errorf("%w: %v", errLinkDown, err)
	}
	l := &wsLink{conn: conn, pending: map[string]chan wsReply{}, ready: make(chan struct{}, 1), done: make(chan struct{})}
	go l.read()
	return l, nil
}

func (l *wsLink) read() {
	defer close(l.done)
	var err error
	for {
		var kind ws.MessageType
		var msg []byte
		kind, msg, err = l.conn.ReadMessage()
		if err != nil {
			break
		}
		if kind != ws.Text {
			continue
		}
		var m wsReply
		if json.Unmarshal(msg, &m) != nil {
			continue
		}
		switch m.Op {
		case "batch":
			b := wireBatch{Commands: m.Commands, Interrupts: m.Interrupts}
			if m.Draining != nil {
				b.Draining = *m.Draining
			}
			l.mu.Lock()
			l.queue = append(l.queue, b)
			l.mu.Unlock()
			select {
			case l.ready <- struct{}{}:
			default:
			}
		case "reply":
			l.mu.Lock()
			ch := l.pending[m.Ref]
			delete(l.pending, m.Ref)
			l.mu.Unlock()
			if ch != nil {
				ch <- m
			}
		case "error":
			if m.Error != nil {
				err = errFromWire(http.StatusConflict, *m.Error)
				if m.Error.Code == CodeStaleSession {
					l.fail(err)
					return
				}
			}
		}
	}
	l.fail(errs.Errorf("%w: %v", errLinkDown, err))
}

func (l *wsLink) fail(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == nil {
		l.err = err
	}
	_ = l.conn.Close()
}

func (l *wsLink) failure() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (l *wsLink) send(m wsIn) error {
	b, err := json.Marshal(m)
	if err != nil {
		return invalid("encode message: %v", err)
	}
	if err := l.conn.WriteMessage(ws.Text, b); err != nil {
		if f := l.failure(); f != nil {
			return f
		}
		return errs.Errorf("%w: %v", errLinkDown, err)
	}
	return nil
}

func (l *wsLink) poll(ctx context.Context, max int, wait time.Duration) (wireBatch, error) {
	if b, ok := l.take(); ok {
		return b, nil
	}
	if err := l.send(wsIn{Op: "pull", Max: max}); err != nil {
		return wireBatch{}, err
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	for {
		select {
		case <-l.ready:
			if b, ok := l.take(); ok {
				return b, nil
			}
			continue
		case <-t.C:
			return wireBatch{}, nil
		case <-l.done:
			return wireBatch{}, l.failure()
		case <-ctx.Done():
			return wireBatch{}, ctx.Err()
		}
	}
}

// take returns the oldest pushed batch, if any.
func (l *wsLink) take() (wireBatch, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.queue) == 0 {
		return wireBatch{}, false
	}
	b := l.queue[0]
	l.queue = l.queue[1:]
	return b, true
}

func (l *wsLink) call(ctx context.Context, op string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return invalid("encode %s: %v", op, err)
	}
	ch := make(chan wsReply, 1)
	l.mu.Lock()
	if l.err != nil {
		err := l.err
		l.mu.Unlock()
		return err
	}
	l.next++
	ref := strconv.Itoa(l.next)
	l.pending[ref] = ch
	l.mu.Unlock()
	if err := l.send(wsIn{Op: op, Ref: ref, Body: body}); err != nil {
		l.mu.Lock()
		delete(l.pending, ref)
		l.mu.Unlock()
		return err
	}
	select {
	case m := <-ch:
		if m.Error != nil {
			return errFromWire(codeStatus(m.Error.Code), *m.Error)
		}
		if out != nil && len(m.Body) != 0 {
			return json.Unmarshal(m.Body, out)
		}
		return nil
	case <-l.done:
		return l.failure()
	case <-ctx.Done():
		l.mu.Lock()
		delete(l.pending, ref)
		l.mu.Unlock()
		return ctx.Err()
	}
}

func (l *wsLink) close() {
	_ = l.conn.WriteClose(1000, "bye")
	_ = l.conn.Close()
	<-l.done
}
