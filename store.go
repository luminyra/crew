package crew

import (
	"context"
	"encoding/json/jsontext"
	"time"
)

// Store keeps crew's own rows: executors with their session generation,
// the commands each session holds, and the interrupts waiting for
// delivery. Commands themselves are tide processes in the tide store.
// [NewSQLStore] keeps the rows in PostgreSQL (or SQLite, for tests) next to
// tide's table and in the same transactions; [NewMemoryStore] keeps them in
// memory, with tide's memory store, for tests.
type Store interface {
	// tx runs fn in a transaction, joining one that ctx carries.
	tx(ctx context.Context, fn func(ctx context.Context) error) error
	// afterCommit runs fn once the transaction in ctx commits, or at once.
	afterCommit(ctx context.Context, fn func())
	// lockExecutor reads an executor and locks it until the transaction
	// ends: exclusively, or shared. It returns false when there is none.
	lockExecutor(ctx context.Context, id string, exclusive bool) (executor, bool, error)
	// reserve makes sure a row exists for the executor, so that two first
	// sessions of one executor lock the same row.
	reserve(ctx context.Context, id string) error
	saveExecutor(ctx context.Context, e executor) error
	// touch sets seen of the executor if its open session has generation
	// gen, and reports whether it did.
	touch(ctx context.Context, id string, gen int64, seen time.Time) (bool, error)
	executors(ctx context.Context, after string, limit int) ([]executor, error)

	hold(ctx context.Context, command string) (hold, bool, error)
	holds(ctx context.Context, executor string) ([]hold, error)
	putHold(ctx context.Context, h hold) error
	deleteHold(ctx context.Context, command string) (hold, bool, error)

	interrupts(ctx context.Context, executor string) ([]interrupt, error)
	putInterrupt(ctx context.Context, i interrupt) error
	deleteInterrupt(ctx context.Context, command string) error
}

// executor is an executor's row.
type executor struct {
	ID           string
	Generation   int64
	Open         bool
	Draining     bool
	Capabilities []Capability
	Info         jsontext.Value
	Leaving      string
	Opened       time.Time
	Seen         time.Time
	Closed       time.Time
}

// hold records that a session holds a command: delivered or running.
type hold struct {
	Command    string
	Kind       string
	Executor   string
	Generation int64
	Delivery   int64
	State      State
	Since      time.Time
}

// interrupt is a cancellation waiting for the executor to acknowledge it.
type interrupt struct {
	Command    string
	Kind       string
	Executor   string
	Generation int64
	Delivery   int64
	Reason     string
	Requested  time.Time
}
