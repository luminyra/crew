package crew

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type faultResults struct {
	pending []PendingResult
	saves   atomic.Int32
	removed chan bool
}

func (s *faultResults) Pending(context.Context) ([]PendingResult, error) {
	return s.pending, nil
}

func (s *faultResults) Save(context.Context, PendingResult) error {
	if s.saves.Add(1) == 1 {
		return errBoom
	}
	return nil
}

func (s *faultResults) Remove(_ context.Context, _ PendingResult, confirmed bool) error {
	s.removed <- confirmed
	return errBoom
}

func TestPendingResumeRejectsInvalidRecordsAndReplies(t *testing.T) {
	res := PendingResult{Kind: "fetch", ID: "cmd", Delivery: 1, State: Succeeded, ResultID: "r"}
	s := &faultResults{pending: []PendingResult{res, res}}
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		writeJSON(w, http.StatusOK, wireOpened{Generation: 2})
	}))
	defer srv.Close()
	worker := Worker{
		URL: srv.URL, Results: s, Logger: quiet,
		Handler: func(context.Context, *Job) (any, error) {
			panic("unexpected handler")
		},
	}
	if err := worker.Run(t.Context()); !errors.Is(err, ErrInvalid) || requests.Load() != 0 {
		t.Fatalf("duplicate: %v, requests: %d", err, requests.Load())
	}
	s.pending = s.pending[:1]
	if err := worker.Run(t.Context()); !errors.Is(err, ErrInvalid) || requests.Load() != 1 {
		t.Fatalf("missing: %v, requests: %d", err, requests.Load())
	}
	refs := []Ref{res.Ref}
	if err := checkResume(refs, wireOpened{Resumed: refs, Gone: refs}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("contradictory: %v", err)
	}
	other := res.Ref
	other.Delivery++
	if err := checkResume(refs, wireOpened{Resumed: []Ref{other}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong delivery: %v", err)
	}
}

func TestResultSaveRetry(t *testing.T) {
	h, _, _ := newTestHub(t, NewMemoryStore(), nil)
	h.cfg.Now = time.Now
	srv := httptest.NewServer(h.Handler(HandlerConfig{
		Identify: func(*http.Request) (string, error) { return "e1", nil },
	}))
	defer srv.Close()
	s := &faultResults{removed: make(chan bool, 1)}
	var count atomic.Int32
	w := Worker{
		URL: srv.URL, Results: s, Logger: quiet, Backoff: fastRetry,
		Handler: func(context.Context, *Job) (any, error) {
			count.Add(1)
			return true, nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := h.Enqueue(ctx, Enqueue{Kind: "fetch"}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	select {
	case confirmed := <-s.removed:
		if !confirmed || s.saves.Load() != 2 || count.Load() != 1 {
			t.Errorf("confirmed=%v saves=%d handler=%d", confirmed, s.saves.Load(), count.Load())
		}
	case <-ctx.Done():
		t.Error(ctx.Err())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
