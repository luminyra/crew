package crew_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/crew"
)

// crashTransport kills the process on its first result request, either
// before the request reaches the hub or after the hub commits the result
// but before the worker sees the acknowledgement.
type crashTransport struct{ after bool }

func (tr crashTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path != "/crew/v1/result" {
		return http.DefaultTransport.RoundTrip(req)
	}
	if tr.after {
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			os.Exit(17)
		}
		resp.Body.Close()
	}
	os.Exit(0)
	return nil, nil
}

func TestResultCrashHelper(t *testing.T) {
	dir := os.Getenv("CREW_TEST_RESULT_DIR")
	if dir == "" {
		t.Skip("subprocess only")
	}
	store, err := crew.NewFileResultStore(dir, "e1")
	if err != nil {
		t.Fatal(err)
	}
	w := &crew.Worker{
		URL:     os.Getenv("CREW_TEST_RESULT_URL"),
		Client:  &http.Client{Transport: crashTransport{after: os.Getenv("CREW_TEST_RESULT_AFTER") == "yes"}},
		Header:  http.Header{"X-Executor": {"e1"}},
		Results: store,
		Handler: func(context.Context, *crew.Job) (any, error) {
			return echo{Text: "once"}, nil
		},
	}
	t.Fatalf("worker returned before crashing: %v", w.Run(t.Context()))
}

// recordingStore exposes the result disposition to the test. The
// underlying file store is reopened in the parent after the crash.
type recordingStore struct {
	crew.ResultStore
	retired chan bool
}

func (s recordingStore) Remove(ctx context.Context, result crew.PendingResult, confirmed bool) error {
	err := s.ResultStore.Remove(ctx, result, confirmed)
	s.retired <- confirmed
	return err
}

func TestWorkerRestartsWithResult(t *testing.T) {
	for _, scenario := range []string{"resume", "ack-lost", "canceled", "unknown"} {
		t.Run(scenario, func(t *testing.T) {
			s := newServer(t)
			ctx := t.Context()
			c, err := s.hub.Enqueue(ctx, crew.Enqueue{Kind: "slow", Executor: "e1"})
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			helper, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(helper, os.Args[0], "-test.run=^TestResultCrashHelper$")
			cmd.Env = append(os.Environ(), "CREW_TEST_RESULT_DIR="+dir, "CREW_TEST_RESULT_URL="+s.url)
			if scenario == "ack-lost" {
				cmd.Env = append(cmd.Env, "CREW_TEST_RESULT_AFTER=yes")
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("helper: %v: %s", err, out)
			}
			store, err := crew.NewFileResultStore(dir, "e1")
			if err != nil {
				t.Fatal(err)
			}
			pending, err := store.Pending(ctx)
			if err != nil || len(pending) != 1 || pending[0].ID != c.ID || pending[0].Delivery != 1 {
				t.Fatalf("pending %+v, error %v", pending, err)
			}
			want := crew.Succeeded
			switch scenario {
			case "ack-lost":
				s.waitState(t, c, crew.Succeeded)
			case "canceled":
				want = crew.Canceled
				if _, err := s.hub.Cancel(ctx, c.Kind, c.ID, "stop"); err != nil {
					t.Fatal(err)
				}
			case "unknown":
				want = crew.Unknown
				// Explicitly release the delivery. A late result could
				// settle Unknown, but the recovering worker must not.
				if _, err := s.hub.Open(ctx, "e1", crew.Open{}); err != nil {
					t.Fatal(err)
				}
				s.waitState(t, c, want)
			default:
				s.waitState(t, c, crew.Running)
			}
			retired := make(chan bool, 1)
			var calls atomic.Int32
			stop := s.worker(t, &crew.Worker{
				Results: recordingStore{ResultStore: store, retired: retired},
				Handler: func(context.Context, *crew.Job) (any, error) {
					calls.Add(1)
					return nil, errors.New("replayed")
				},
			})
			select {
			case confirmed := <-retired:
				if confirmed != (scenario == "resume") {
					t.Fatalf("confirmed = %v", confirmed)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("result never retired")
			}
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			got := s.waitState(t, c, want)
			if got.Attempts != 1 || calls.Load() != 0 {
				t.Fatalf("attempts %d, handlers replayed %d", got.Attempts, calls.Load())
			}
			if want == crew.Succeeded {
				if string(got.Output) != `{"text":"once"}` {
					t.Fatalf("output %s", got.Output)
				}
				// Only the exact same result ID is accepted as a duplicate.
				o, err := s.hub.Open(ctx, "e1", crew.Open{})
				if err != nil {
					t.Fatal(err)
				}
				res := crew.Result{ID: pending[0].ResultID, State: got.State, Output: got.Output}
				if dup, err := s.hub.Finish(ctx, o.Session, pending[0].Ref, res); err != nil || !dup {
					t.Fatalf("duplicate %v, error %v", dup, err)
				}
			}
			if left, err := store.Pending(ctx); err != nil || len(left) != 0 {
				t.Fatalf("pending after retirement: %+v, error %v", left, err)
			}
		})
	}
}

func TestFileResultStore(t *testing.T) {
	ctx := t.Context()
	base := t.TempDir()
	if _, err := crew.NewFileResultStore(base, ""); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("empty scope: %v", err)
	}
	store, err := crew.NewFileResultStore(base, "one")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(ctx, crew.PendingResult{}); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("empty result: %v", err)
	}
	res := crew.PendingResult{
		Kind: "slow", ID: "A", Delivery: 1,
		ResultID: "r1",
		State:    crew.Failed,
		Error:    &crew.Error{Code: "rejected", Message: "denied"},
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for range 2 {
		if err := store.Save(ctx, res); err != nil {
			t.Fatal(err)
		}
	}
	files, err := filepath.Glob(filepath.Join(base, "*", "*.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("files %v, error %v", files, err)
	}
	d := filepath.Dir(files[0])
	if err := os.WriteFile(filepath.Join(d, ".pending-xyz"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	other, err := crew.NewFileResultStore(base, "two")
	if err != nil {
		t.Fatal(err)
	}
	if left, err := other.Pending(ctx); err != nil || len(left) != 0 {
		t.Fatalf("other scope %+v, error %v", left, err)
	}
	if err := store.Save(canceled, res); !errors.Is(err, context.Canceled) {
		t.Fatalf("save: %v", err)
	}
	if _, err := store.Pending(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("load: %v", err)
	}
	if err := store.Remove(canceled, res, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("remove: %v", err)
	}
	got, err := store.Pending(ctx)
	if err != nil || len(got) != 1 || got[0].Error == nil || *got[0].Error != *res.Error {
		t.Fatalf("failed result %+v, error %v", got, err)
	}
	for range 2 {
		if err := store.Remove(ctx, res, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(files[0], []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	w := &crew.Worker{URL: "http://unused", Results: store, Handler: echoHandler}
	if err := w.Run(ctx); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("corrupt record: %v", err)
	}
	if err := os.Chmod(files[0], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pending(ctx); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("public result: %v", err)
	}
	if err := os.Chmod(d, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := crew.NewFileResultStore(base, "one"); !errors.Is(err, crew.ErrInvalid) {
		t.Fatalf("public directory: %v", err)
	}
}
