package crew_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/crew"
	"github.com/luminyra/resil"
	"github.com/luminyra/seal/pass"
	"github.com/luminyra/tide"
	"github.com/luminyra/trans/ws"
)

// server is a hub behind an httptest server, identified by the
// X-Executor header standing in for the gateway.
type server struct {
	hub   *crew.Hub
	srv   *httptest.Server
	url   string
	tide  *tide.MemoryStore
	ws    *ws.Server
	stop  context.CancelFunc
	sweep chan struct{}
}

func identify(r *http.Request) (string, error) {
	if id := r.Header.Get("X-Executor"); id != "" {
		return id, nil
	}
	return "", crew.ErrUnauthenticated
}

func newServer(t *testing.T, kinds ...crew.Kind) *server {
	t.Helper()
	if len(kinds) == 0 {
		kinds = []crew.Kind{{Name: "echo", Idempotent: true}, {Name: "slow"}}
	}
	ts := tide.NewMemoryStore()
	engine, err := tide.New(ts, tide.Config{})
	if err != nil {
		t.Fatal(err)
	}
	hub, err := crew.New(crew.Config{
		Engine: engine, Store: crew.NewMemoryStore(), Kinds: kinds,
		AckTimeout: 500 * time.Millisecond, LeaseTTL: 3 * time.Second, HeartbeatTimeout: 2 * time.Second,
		MaxPollWait: 300 * time.Millisecond, PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := &server{hub: hub, tide: ts, ws: &ws.Server{}, sweep: make(chan struct{})}
	mux := http.NewServeMux()
	mux.Handle("/crew/", http.StripPrefix("/crew", hub.Handler(crew.HandlerConfig{Identify: identify, WebSocket: s.ws})))
	s.srv = httptest.NewServer(mux)
	s.url = s.srv.URL + "/crew"
	ctx, cancel := context.WithCancel(context.Background())
	s.stop = cancel
	go func() {
		defer close(s.sweep)
		for ctx.Err() == nil {
			_, _ = engine.Sweep(ctx)
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-s.sweep
		_ = s.ws.Shutdown(context.Background())
		s.srv.Close()
	})
	return s
}

// worker runs a Worker until the test ends or stop is called.
func (s *server) worker(t *testing.T, w *crew.Worker) (stop func() error) {
	t.Helper()
	w.URL = s.url
	if w.Header == nil {
		w.Header = http.Header{"X-Executor": {"e1"}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var result error
	stopped := false
	stop = func() error {
		if !stopped {
			stopped = true
			cancel()
			result = <-done
		}
		return result
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *server) waitState(t *testing.T, c crew.Command, want crew.State) crew.Command {
	t.Helper()
	var got crew.Command
	eventually(t, string(want), func() bool {
		var err error
		got, err = s.hub.Get(t.Context(), c.Kind, c.ID)
		return err == nil && got.State == want
	})
	return got
}

type echo struct {
	Text string `json:"text"`
}

func echoHandler(ctx context.Context, job *crew.Job) (any, error) {
	var in echo
	if err := job.Decode(&in); err != nil {
		return nil, err
	}
	if err := job.Progress(ctx, map[string]int{"pct": 100}); err != nil {
		return nil, err
	}
	if in.Text == "fail" {
		return nil, &crew.Error{Code: "bad_text", Message: "asked to fail"}
	}
	return echo{Text: in.Text + "!"}, nil
}

func modes(t *testing.T, fn func(t *testing.T, webSocket bool)) {
	for _, mode := range []struct {
		name string
		ws   bool
	}{{"LongPoll", false}, {"WebSocket", true}} {
		t.Run(mode.name, func(t *testing.T) { fn(t, mode.ws) })
	}
}

func TestWorkerRunsCommands(t *testing.T) {
	modes(t, func(t *testing.T, webSocket bool) {
		s := newServer(t)
		var sessions atomic.Int64
		stop := s.worker(t, &crew.Worker{
			Handler: echoHandler, WebSocket: webSocket, Concurrency: 4,
			Capabilities: []crew.Capability{{Name: "echo", Version: "1.0"}}, Info: map[string]string{"version": "test"},
			OnSession: func(int64) { sessions.Add(1) },
		})
		ctx := t.Context()
		var cmds []crew.Command
		for i := range 6 {
			c, err := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo", Payload: echo{Text: "hi" + strconv.Itoa(i)}})
			if err != nil {
				t.Fatal(err)
			}
			cmds = append(cmds, c)
		}
		failing, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo", Payload: echo{Text: "fail"}})
		for i, c := range cmds {
			got := s.waitState(t, c, crew.Succeeded)
			if string(got.Output) != `{"text":"hi`+strconv.Itoa(i)+`!"}` || string(got.Progress) != `{"pct":100}` {
				t.Fatalf("command %+v", got)
			}
		}
		got := s.waitState(t, failing, crew.Failed)
		if got.Error == nil || got.Error.Code != "bad_text" {
			t.Fatalf("failed command %+v", got)
		}
		e, err := s.hub.Executor(ctx, "e1")
		if err != nil || !e.Online || string(e.Info) != `{"version":"test"}` {
			t.Fatalf("executor %+v %v", e, err)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if e, _ := s.hub.Executor(ctx, "e1"); e.Open || e.Leaving != "stop" {
			t.Fatalf("executor after stop %+v", e)
		}
		if sessions.Load() != 1 {
			t.Fatalf("%d sessions", sessions.Load())
		}
	})
}

func TestWorkerInterrupt(t *testing.T) {
	modes(t, func(t *testing.T, webSocket bool) {
		s := newServer(t)
		started := make(chan struct{}, 1)
		causes := make(chan error, 1)
		s.worker(t, &crew.Worker{WebSocket: webSocket, Handler: func(ctx context.Context, job *crew.Job) (any, error) {
			started <- struct{}{}
			<-ctx.Done()
			causes <- context.Cause(ctx)
			return nil, ctx.Err()
		}})
		ctx := t.Context()
		c, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow"})
		<-started
		s.waitState(t, c, crew.Running)
		if _, err := s.hub.Cancel(ctx, "slow", c.ID, "user pressed stop"); err != nil {
			t.Fatal(err)
		}
		select {
		case cause := <-causes:
			if !errors.Is(cause, crew.ErrInterrupted) {
				t.Fatalf("cause %v", cause)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("handler was not interrupted")
		}
		got := s.waitState(t, c, crew.Canceled)
		if got.Reason != "user pressed stop" {
			t.Fatalf("command %+v", got)
		}
	})
}

func TestWorkerReconnectsAfterTakeover(t *testing.T) {
	modes(t, func(t *testing.T, webSocket bool) {
		s := newServer(t)
		release := make(chan struct{})
		var gens []int64
		gensCh := make(chan int64, 4)
		s.worker(t, &crew.Worker{WebSocket: webSocket, OnSession: func(g int64) { gensCh <- g },
			Backoff: resilFast(),
			Handler: func(ctx context.Context, job *crew.Job) (any, error) {
				<-release
				return "done", nil
			}})
		gens = append(gens, <-gensCh)
		ctx := t.Context()
		c, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow"})
		s.waitState(t, c, crew.Running)
		// Another process opens a session for the same executor and
		// immediately closes it: the worker is fenced, reconnects and
		// resumes its running command... which the fencing made Unknown,
		// since the interloper did not resume it.
		o, err := s.hub.Open(ctx, "e1", crew.Open{})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.hub.Close(ctx, o.Session, "test"); err != nil {
			t.Fatal(err)
		}
		gens = append(gens, <-gensCh)
		if gens[1] <= o.Session.Generation {
			t.Fatalf("generations %v after %d", gens, o.Session.Generation)
		}
		s.waitState(t, c, crew.Unknown)
		close(release)
		// The worker's current session reports the late result, which
		// settles the unknown outcome.
		got := s.waitState(t, c, crew.Succeeded)
		if string(got.Output) != `"done"` {
			t.Fatalf("command %+v", got)
		}
	})
}

func TestWorkerResumesAfterReconnect(t *testing.T) {
	s := newServer(t)
	release := make(chan struct{})
	gensCh := make(chan int64, 4)
	s.worker(t, &crew.Worker{OnSession: func(g int64) { gensCh <- g }, Backoff: resilFast(),
		Handler: func(ctx context.Context, job *crew.Job) (any, error) {
			<-release
			return 1, nil
		}})
	g1 := <-gensCh
	ctx := t.Context()
	c, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow"})
	s.waitState(t, c, crew.Running)
	// Kill the connection under the worker: its polls fail until the
	// server comes back; here we just drop every open connection.
	s.srv.CloseClientConnections()
	select {
	case g2 := <-gensCh:
		if g2 != g1+1 {
			t.Fatalf("generation %d after %d", g2, g1)
		}
	case <-time.After(5 * time.Second):
		// The worker kept its session: polls simply retried. That is fine.
	}
	close(release)
	s.waitState(t, c, crew.Succeeded)
}

func TestWorkerDrainsOnStop(t *testing.T) {
	modes(t, func(t *testing.T, webSocket bool) {
		s := newServer(t)
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		stop := s.worker(t, &crew.Worker{WebSocket: webSocket, DrainTimeout: 5 * time.Second,
			Handler: func(ctx context.Context, job *crew.Job) (any, error) {
				started <- struct{}{}
				<-release
				return "finished", nil
			}})
		ctx := t.Context()
		c, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow"})
		<-started
		other, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow"})
		stopped := make(chan error, 1)
		go func() { stopped <- stop() }()
		// The command finishes only once the worker is draining.
		eventually(t, "draining", func() bool {
			e, err := s.hub.Executor(ctx, "e1")
			return err == nil && e.Draining
		})
		close(release)
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		got, _ := s.hub.Get(ctx, "slow", c.ID)
		if got.State != crew.Succeeded {
			t.Fatalf("drained command %+v", got)
		}
		if got, _ := s.hub.Get(ctx, "slow", other.ID); got.State != crew.Queued {
			t.Fatalf("second command %+v", got)
		}
	})
}

func TestWorkerAbandonsAfterDrainTimeout(t *testing.T) {
	s := newServer(t)
	started := make(chan struct{}, 1)
	stop := s.worker(t, &crew.Worker{DrainTimeout: 100 * time.Millisecond,
		Handler: func(ctx context.Context, job *crew.Job) (any, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}})
	c, _ := s.hub.Enqueue(t.Context(), crew.Enqueue{Kind: "echo", Payload: echo{}})
	<-started
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	// No result was sent: the lease runs out and the idempotent command
	// is queued again.
	if got, _ := s.hub.Get(t.Context(), "echo", c.ID); got.State != crew.Running {
		t.Fatalf("command %+v", got)
	}
	s.waitState(t, c, crew.Queued)
}

func TestWorkerStopsWithStuckHandler(t *testing.T) {
	s := newServer(t)
	started := make(chan struct{}, 1)
	stuck := make(chan struct{})
	t.Cleanup(func() { close(stuck) })
	stop := s.worker(t, &crew.Worker{DrainTimeout: 50 * time.Millisecond,
		Handler: func(ctx context.Context, job *crew.Job) (any, error) {
			started <- struct{}{}
			<-stuck // ignores ctx
			return nil, nil
		}})
	c, _ := s.hub.Enqueue(t.Context(), crew.Enqueue{Kind: "echo", Payload: echo{}})
	<-started
	done := make(chan error, 1)
	go func() { done <- stop() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return with a handler that ignores its context")
	}
	if ex, err := s.hub.Executor(t.Context(), "e1"); err != nil || ex.Open || ex.Leaving != "stop" {
		t.Fatalf("session not closed: %+v, %v", ex, err)
	}
	if got, _ := s.hub.Get(t.Context(), "echo", c.ID); got.State != crew.Running {
		t.Fatalf("command %+v", got)
	}
}

func TestWorkerFatalErrors(t *testing.T) {
	s := newServer(t)
	w := &crew.Worker{URL: s.url, Handler: echoHandler}
	if err := w.Run(t.Context()); !errors.Is(err, crew.ErrUnauthenticated) {
		t.Fatalf("no identity: %v", err)
	}
	if err := (&crew.Worker{}).Run(t.Context()); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("empty worker: %v", err)
	}
	if err := (&crew.Worker{URL: s.url, Handler: echoHandler, Concurrency: -1}).Run(t.Context()); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("negative concurrency: %v", err)
	}
	w = &crew.Worker{URL: s.url, Handler: echoHandler, Header: http.Header{"X-Executor": {"e1"}},
		Capabilities: []crew.Capability{{}}}
	if err := w.Run(t.Context()); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("bad capability: %v", err)
	}
	w = &crew.Worker{URL: s.url, Handler: echoHandler, Header: http.Header{"X-Executor": {"e1"}}, Info: func() {}}
	if err := w.Run(t.Context()); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("bad info: %v", err)
	}
}

func TestWorkerHandlerPanicsAndBadOutput(t *testing.T) {
	s := newServer(t)
	s.worker(t, &crew.Worker{Concurrency: 2, Handler: func(ctx context.Context, job *crew.Job) (any, error) {
		var in echo
		_ = job.Decode(&in)
		switch in.Text {
		case "panic":
			panic("boom")
		case "chan":
			return make(chan int), nil
		case "nopayload":
			return nil, nil
		}
		return nil, errors.New("plain")
	}})
	ctx := t.Context()
	p, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo", Payload: echo{Text: "panic"}})
	b, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo", Payload: echo{Text: "chan"}})
	n, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo", Payload: echo{Text: "nopayload"}})
	e, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo"})
	for i, c := range []crew.Command{p, b, e} {
		code := []string{"panic", "bad_output", "error"}[i]
		got := s.waitState(t, c, crew.Failed)
		if got.Error == nil || got.Error.Code != code {
			t.Fatalf("command %+v, want code %s", got, code)
		}
	}
	if got := s.waitState(t, n, crew.Succeeded); got.Output != nil {
		t.Fatalf("command %+v", got)
	}
}

// call sends one raw request.
func call(t *testing.T, s *server, method, path, executor string, gen int64, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, s.url+path, bytes.NewBufferString(body))
	if executor != "" {
		req.Header.Set("X-Executor", executor)
	}
	if gen != 0 {
		req.Header.Set(crew.HeaderGeneration, strconv.FormatInt(gen, 10))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func code(body map[string]any) string {
	e, _ := body["error"].(map[string]any)
	c, _ := e["code"].(string)
	return c
}

func TestHTTPProtocol(t *testing.T) {
	s := newServer(t)
	ctx := t.Context()
	st, body := call(t, s, "POST", "/v1/sessions", "e1", 0, `{"capabilities":[{"name":"echo"}],"info":{"v":1}}`)
	if st != 200 || body["generation"] != 1.0 || body["lease_ttl_ms"] != 3000.0 || body["max_poll_wait_ms"] != 300.0 {
		t.Fatalf("open: %d %v", st, body)
	}
	c, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "echo", Payload: echo{Text: "x"}})
	st, body = call(t, s, "POST", "/v1/poll", "e1", 1, `{"max":1,"wait_ms":0}`)
	cmds, _ := body["commands"].([]any)
	if st != 200 || len(cmds) != 1 {
		t.Fatalf("poll: %d %v", st, body)
	}
	cmd := cmds[0].(map[string]any)
	if cmd["id"] != c.ID || cmd["kind"] != "echo" || cmd["delivery"] != 1.0 || cmd["attempt"] != 1.0 {
		t.Fatalf("command %v", cmd)
	}
	ref := `"kind":"echo","id":"` + c.ID + `","delivery":1`
	st, body = call(t, s, "POST", "/v1/ack", "e1", 1, `{`+ref+`}`)
	if st != 200 || body["duplicate"] != false {
		t.Fatalf("ack: %d %v", st, body)
	}
	st, body = call(t, s, "POST", "/v1/ack", "e1", 1, `{`+ref+`}`)
	if st != 200 || body["duplicate"] != true {
		t.Fatalf("second ack: %d %v", st, body)
	}
	if st, body = call(t, s, "POST", "/v1/progress", "e1", 1, `{`+ref+`,"progress":{"step":2}}`); st != 200 {
		t.Fatalf("progress: %d %v", st, body)
	}
	if st, body = call(t, s, "POST", "/v1/heartbeat", "e1", 1, ``); st != 200 || body["draining"] != false {
		t.Fatalf("heartbeat: %d %v", st, body)
	}
	// A second process takes over: the first one's requests are stale.
	st, body = call(t, s, "POST", "/v1/sessions", "e1", 0, `{"resume":[{`+ref+`}]}`)
	resumed, _ := body["resumed"].([]any)
	if st != 200 || body["generation"] != 2.0 || body["fenced"] != 1.0 || len(resumed) != 1 {
		t.Fatalf("takeover: %d %v", st, body)
	}
	st, body = call(t, s, "POST", "/v1/result", "e1", 1, `{`+ref+`,"result_id":"r1","state":"succeeded","output":7}`)
	if st != 409 || code(body) != crew.CodeStaleSession {
		t.Fatalf("stale result: %d %v", st, body)
	}
	st, body = call(t, s, "POST", "/v1/result", "e1", 2, `{`+ref+`,"result_id":"r1","state":"succeeded","output":7}`)
	if st != 200 || body["duplicate"] != false {
		t.Fatalf("result: %d %v", st, body)
	}
	st, body = call(t, s, "POST", "/v1/result", "e1", 2, `{`+ref+`,"result_id":"r2","state":"failed"}`)
	if st != 409 || code(body) != crew.CodeFinished {
		t.Fatalf("second result: %d %v", st, body)
	}
	if e, _ := body["error"].(map[string]any); e["state"] != "succeeded" {
		t.Fatalf("finished state: %v", body)
	}
	if st, _ = call(t, s, "POST", "/v1/interrupt-ack", "e1", 2, `{`+ref+`}`); st != 200 {
		t.Fatalf("interrupt ack: %d", st)
	}
	if st, body = call(t, s, "POST", "/v1/drain", "e1", 2, ``); st != 200 || body["draining"] != true {
		t.Fatalf("drain: %d %v", st, body)
	}
	for _, tc := range []struct {
		path, executor string
		gen            int64
		body           string
		status         int
		code           string
	}{
		{"/v1/poll", "", 2, `{}`, 401, crew.CodeUnauthenticated},
		{"/v1/poll", "e1", 0, `{}`, 400, crew.CodeInvalid},
		{"/v1/poll", "e1", 2, `{"max":-1}`, 400, crew.CodeInvalid},
		{"/v1/poll", "e1", 2, `not json`, 400, crew.CodeInvalid},
		{"/v1/ack", "e1", 2, `{"kind":"nope","id":"x","delivery":1}`, 400, crew.CodeInvalid},
		{"/v1/ack", "e1", 2, `{"kind":"echo","id":"x","delivery":1}`, 404, crew.CodeNotFound},
		{"/v1/progress", "e1", 2, `{"kind":"echo","id":"x","delivery":1}`, 400, crew.CodeInvalid},
		{"/v1/result", "e1", 2, `{"kind":"echo","id":"x","delivery":1,"result_id":"r","state":"weird"}`, 400, crew.CodeInvalid},
		{"/v1/result", "e1", 2, `{"kind":"echo","id":"x","delivery":1,"state":"failed"}`, 400, crew.CodeInvalid},
		{"/v1/sessions", "", 0, `{}`, 401, crew.CodeUnauthenticated},
		{"/v1/sessions", "e9", 0, `{"capabilities":[{"name":""}]}`, 400, crew.CodeInvalid},
		{"/v1/sessions", "e9", 0, `[`, 400, crew.CodeInvalid},
		{"/v1/sessions", "e9", 0, `{"pad":"` + string(bytes.Repeat([]byte("x"), 2<<20)) + `"}`, 400, crew.CodeInvalid},
		{"/v1/heartbeat", "e1", 2, `{"pad":"` + string(bytes.Repeat([]byte("x"), 2<<20)) + `"}`, 400, crew.CodeInvalid},
		{"/v1/close", "e1", 2, `[`, 400, crew.CodeInvalid},
	} {
		if st, body := call(t, s, "POST", tc.path, tc.executor, tc.gen, tc.body); st != tc.status || code(body) != tc.code {
			t.Errorf("%s %s: %d %v, want %d %s", tc.path, tc.body[:min(len(tc.body), 40)], st, body, tc.status, tc.code)
		}
	}
	if st, _ = call(t, s, "POST", "/v1/close", "e1", 2, `{"leaving":"stop"}`); st != 200 {
		t.Fatalf("close: %d", st)
	}
	if st, body = call(t, s, "GET", "/v1/connect", "e1", 2, ``); st != 409 || code(body) != crew.CodeStaleSession {
		t.Fatalf("connect stale: %d %v", st, body)
	}
}

func TestWebSocketProtocol(t *testing.T) {
	s := newServer(t)
	ctx := t.Context()
	o, err := s.hub.Open(ctx, "e1", crew.Open{})
	if err != nil {
		t.Fatal(err)
	}
	d := ws.Dialer{Header: http.Header{"X-Executor": {"e1"}}}
	url := "ws" + s.url[len("http"):] + "/v1/connect?generation=" + strconv.FormatInt(o.Session.Generation, 10)
	conn, _, err := d.Dial(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	send := func(m string) {
		if err := conn.WriteMessage(ws.Text, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}
	read := func() map[string]any {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(msg, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	first := read() // the initial state
	if first["op"] != "batch" || first["draining"] != false {
		t.Fatalf("first %v", first)
	}
	send(`garbage`)
	if m := read(); m["op"] != "error" {
		t.Fatalf("garbage: %v", m)
	}
	send(`{"op":"poll","ref":"p"}`)
	if m := read(); m["op"] != "reply" || m["error"] == nil {
		t.Fatalf("poll over ws: %v", m)
	}
	send(`{"op":"pull","max":1}`)
	c, _ := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow"})
	m := read()
	cmds, _ := m["commands"].([]any)
	if m["op"] != "batch" || len(cmds) != 1 {
		t.Fatalf("pushed %v", m)
	}
	ref := `{"kind":"slow","id":"` + c.ID + `","delivery":1}`
	send(`{"op":"ack","ref":"a1","body":` + ref + `}`)
	if m := read(); m["op"] != "reply" || m["ref"] != "a1" || m["error"] != nil {
		t.Fatalf("ack reply %v", m)
	}
	if _, err := s.hub.Cancel(ctx, "slow", c.ID, "stop"); err != nil {
		t.Fatal(err)
	}
	m = read()
	ints, _ := m["interrupts"].([]any)
	if m["op"] != "batch" || len(ints) != 1 {
		t.Fatalf("interrupt %v", m)
	}
	send(`{"op":"interrupt-ack","ref":"i1","body":` + ref + `}`)
	if m := read(); m["op"] != "reply" || m["ref"] != "i1" {
		t.Fatalf("interrupt ack %v", m)
	}
	send(`{"op":"result","ref":"r1","body":{"kind":"slow","id":"` + c.ID + `","delivery":1,"result_id":"x","state":"succeeded"}}`)
	if m := read(); m["op"] != "reply" || code(m) != crew.CodeFinished {
		t.Fatalf("result after cancel %v", m)
	}
	if err := s.hub.Drain(ctx, "e1"); err != nil {
		t.Fatal(err)
	}
	if m := read(); m["draining"] != true {
		t.Fatalf("draining %v", m)
	}
	// A new session fences this connection.
	if _, err := s.hub.Open(ctx, "e1", crew.Open{}); err != nil {
		t.Fatal(err)
	}
	if m := read(); m["op"] != "error" || code(m) != crew.CodeStaleSession {
		t.Fatalf("fenced %v", m)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _, err = conn.ReadMessage()
	var ce *ws.CloseError
	if !errors.As(err, &ce) || ce.Code != crew.CloseStaleSession {
		t.Fatalf("close: %v", err)
	}
}

func TestWebSocketClose(t *testing.T) {
	s := newServer(t)
	ctx := t.Context()
	o, _ := s.hub.Open(ctx, "e1", crew.Open{})
	d := ws.Dialer{Header: http.Header{"X-Executor": {"e1"}, crew.HeaderGeneration: {strconv.FormatInt(o.Session.Generation, 10)}}}
	conn, _, err := d.Dial(ctx, "ws"+s.url[len("http"):]+"/v1/connect")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.WriteMessage(ws.Text, []byte(`{"op":"close","ref":"c","body":{"leaving":"stop"}}`))
	for {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
	if e, _ := s.hub.Executor(ctx, "e1"); e.Open || e.Leaving != "stop" {
		t.Fatalf("executor %+v", e)
	}
}

func TestSealIdentity(t *testing.T) {
	r := httptest.NewRequest("POST", "/", nil)
	if _, err := crew.SealIdentity()(r); !errors.Is(err, crew.ErrUnauthenticated) {
		t.Fatalf("no identity: %v", err)
	}
	r = r.WithContext(pass.WithIdentity(r.Context(), pass.Identity{Subject: "exec-1", AuthMethod: "jwt"}))
	if _, err := crew.SealIdentity("api_key")(r); !errors.Is(err, crew.ErrUnauthenticated) {
		t.Fatalf("wrong method: %v", err)
	}
	if id, err := crew.SealIdentity()(r); err != nil || id != "exec-1" {
		t.Fatalf("identity %q %v", id, err)
	}
	// The default handler reads seal identities with the api_key method.
	s := newServer(t)
	h := s.hub.Handler(crew.HandlerConfig{NoWebSocket: true})
	req := httptest.NewRequest("POST", "/v1/sessions", bytes.NewBufferString(`{}`))
	req = req.WithContext(pass.WithIdentity(req.Context(), pass.Identity{Subject: "exec-1", AuthMethod: "api_key"}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("open: %d %s", rec.Code, rec.Body)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/connect", nil))
	if rec.Code != 404 && rec.Code != 405 {
		t.Fatalf("connect without websocket: %d", rec.Code)
	}
}

func resilFast() resil.Retry {
	return resil.Retry{Delay: 10 * time.Millisecond, MaxDelay: 50 * time.Millisecond}
}

func TestJobDecodeErrors(t *testing.T) {
	s := newServer(t)
	errs := make(chan error, 2)
	s.worker(t, &crew.Worker{Handler: func(ctx context.Context, job *crew.Job) (any, error) {
		var in echo
		err := job.Decode(&in)
		errs <- err
		return nil, err
	}})
	if _, err := s.hub.Enqueue(t.Context(), crew.Enqueue{Kind: "echo", Payload: "text"}); err != nil {
		t.Fatal(err)
	}
	if err := <-errs; !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("decode: %v", err)
	}
}

func TestConnectWithoutUpgrade(t *testing.T) {
	s := newServer(t)
	o, _ := s.hub.Open(t.Context(), "e1", crew.Open{})
	if st, _ := call(t, s, "GET", "/v1/connect", "e1", o.Session.Generation, ``); st != 400 && st != 426 {
		t.Fatalf("plain GET: %d", st)
	}
	if st, body := call(t, s, "GET", "/v1/connect", "", 1, ``); st != 401 || code(body) != crew.CodeUnauthenticated {
		t.Fatalf("anonymous: %d %v", st, body)
	}
}

func TestHTTPMalformedBodies(t *testing.T) {
	s := newServer(t)
	o, _ := s.hub.Open(t.Context(), "e1", crew.Open{})
	for _, op := range []string{"poll", "ack", "progress", "result", "interrupt-ack", "close"} {
		if st, body := call(t, s, "POST", "/v1/"+op, "e1", o.Session.Generation, `[`); st != 400 || code(body) != crew.CodeInvalid {
			t.Errorf("%s: %d %v", op, st, body)
		}
	}
}
