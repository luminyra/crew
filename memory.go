package crew

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"
)

// MemoryStore keeps crew's rows in memory, for tests and for programs
// whose commands need not survive a restart. Use it with tide's memory
// store. Its transactions run one at a time but do not roll back: a
// failed operation may leave partial writes.
type MemoryStore struct {
	op sync.Mutex // held by the running transaction

	mu       sync.Mutex // guards the maps
	execRows map[string]executor
	holdRows map[string]hold
	intRows  map[string]interrupt
}

// NewMemoryStore returns an empty store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{execRows: map[string]executor{}, holdRows: map[string]hold{}, intRows: map[string]interrupt{}}
}

type memoryTxKey struct{ m *MemoryStore }

func (m *MemoryStore) tx(ctx context.Context, fn func(context.Context) error) error {
	if ctx.Value(memoryTxKey{m}) != nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.op.Lock()
	defer m.op.Unlock()
	return fn(context.WithValue(ctx, memoryTxKey{m}, true))
}

func (m *MemoryStore) afterCommit(_ context.Context, fn func()) { fn() }

func (m *MemoryStore) lockExecutor(_ context.Context, id string, _ bool) (executor, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.execRows[id]
	return cloneExecutor(e), ok, nil
}

// reserve needs no row: transactions run one at a time.
func (m *MemoryStore) reserve(context.Context, string) error { return nil }

func (m *MemoryStore) saveExecutor(_ context.Context, e executor) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.execRows[e.ID] = cloneExecutor(e)
	return nil
}

func (m *MemoryStore) touch(_ context.Context, id string, gen int64, seen time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.execRows[id]
	if !ok || !e.Open || e.Generation != gen {
		return false, nil
	}
	e.Seen = seen
	m.execRows[id] = e
	return true, nil
}

func (m *MemoryStore) executors(_ context.Context, after string, limit int) ([]executor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []executor
	for _, e := range m.execRows {
		if e.ID > after {
			out = append(out, cloneExecutor(e))
		}
	}
	slices.SortFunc(out, func(a, b executor) int { return cmp.Compare(a.ID, b.ID) })
	return out[:min(limit, len(out))], nil
}

func (m *MemoryStore) hold(_ context.Context, command string) (hold, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.holdRows[command]
	return h, ok, nil
}

func (m *MemoryStore) holds(_ context.Context, executor string) ([]hold, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []hold
	for _, h := range m.holdRows {
		if h.Executor == executor {
			out = append(out, h)
		}
	}
	slices.SortFunc(out, func(a, b hold) int { return cmp.Compare(a.Command, b.Command) })
	return out, nil
}

func (m *MemoryStore) putHold(_ context.Context, h hold) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.holdRows[h.Command] = h
	return nil
}

func (m *MemoryStore) deleteHold(_ context.Context, command string) (hold, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.holdRows[command]
	delete(m.holdRows, command)
	return h, ok, nil
}

func (m *MemoryStore) interrupts(_ context.Context, executor string) ([]interrupt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []interrupt
	for _, i := range m.intRows {
		if i.Executor == executor {
			out = append(out, i)
		}
	}
	slices.SortFunc(out, func(a, b interrupt) int { return cmp.Compare(a.Command, b.Command) })
	return out, nil
}

func (m *MemoryStore) putInterrupt(_ context.Context, i interrupt) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.intRows[i.Command] = i
	return nil
}

func (m *MemoryStore) deleteInterrupt(_ context.Context, command string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.intRows, command)
	return nil
}

func cloneExecutor(e executor) executor {
	e.Capabilities = slices.Clone(e.Capabilities)
	e.Info = slices.Clone(e.Info)
	return e
}
