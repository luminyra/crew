package crew

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/errs"
)

// SQLConfig configures a [SQLStore].
type SQLConfig struct {
	// Prefix starts the names of crew's tables, optionally with a schema,
	// such as "ops.crew_". Empty means "crew_": the tables are crew_executor,
	// crew_hold and crew_interrupt.
	Prefix string
}

// SQLStore keeps crew's rows in a PostgreSQL or SQLite database reached
// through a github.com/luminyra/cask DB. Use the DB that tide's SQL store
// uses, so that crew's rows and the commands change in one transaction.
// PostgreSQL is the production target: executor rows are locked with FOR
// UPDATE and FOR SHARE, which fences a session against its successor.
// SQLite serializes writers itself; use it with one connection, for tests.
type SQLStore struct {
	db       *cask.DB
	postgres bool
	exec     string
	holdT    string
	intr     string
	index    string
}

// NewSQLStore returns a store on db. Apply [SQLStore.Schema] before use.
func NewSQLStore(db *cask.DB, cfg SQLConfig) (*SQLStore, error) {
	if db == nil {
		return nil, invalid("nil cask DB")
	}
	s := &SQLStore{db: db}
	switch name := db.Dialect().Name(); name {
	case "postgresql":
		s.postgres = true
	case "sqlite":
	default:
		return nil, invalid("unsupported dialect %q", name)
	}
	prefix := cfg.Prefix
	if prefix == "" {
		prefix = "crew_"
	}
	parts := strings.Split(prefix, ".")
	if len(parts) > 2 {
		return nil, invalid("table prefix %q", prefix)
	}
	for _, p := range parts {
		if !identifier(p) {
			return nil, invalid("table prefix %q", prefix)
		}
	}
	s.exec, s.holdT, s.intr = prefix+"executor", prefix+"hold", prefix+"interrupt"
	s.index = parts[len(parts)-1]
	return s, nil
}

func identifier(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		if c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// Schema returns the statements that create crew's tables and indexes, if
// they do not exist. Run them one at a time, or put them in a migration,
// next to tide's and the outbox's.
func (s *SQLStore) Schema() []string {
	bigint, json, ts, boolean := "BIGINT", "JSONB", "TIMESTAMPTZ", "BOOLEAN"
	if !s.postgres {
		bigint, json, ts, boolean = "INTEGER", "TEXT", "INTEGER", "INTEGER"
	}
	i := s.index
	return []string{
		`CREATE TABLE IF NOT EXISTS ` + s.exec + ` (
	id TEXT PRIMARY KEY,
	generation ` + bigint + ` NOT NULL,
	open ` + boolean + ` NOT NULL,
	draining ` + boolean + ` NOT NULL,
	capabilities ` + json + `,
	info ` + json + `,
	leaving TEXT NOT NULL DEFAULT '',
	opened_at ` + ts + `,
	seen_at ` + ts + `,
	closed_at ` + ts + `
)`,
		`CREATE TABLE IF NOT EXISTS ` + s.holdT + ` (
	command_id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	executor TEXT NOT NULL,
	generation ` + bigint + ` NOT NULL,
	delivery ` + bigint + ` NOT NULL,
	state TEXT NOT NULL,
	since ` + ts + ` NOT NULL
)`,
		`CREATE INDEX IF NOT EXISTS ` + i + `hold_executor ON ` + s.holdT + ` (executor, command_id)`,
		`CREATE TABLE IF NOT EXISTS ` + s.intr + ` (
	command_id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	executor TEXT NOT NULL,
	generation ` + bigint + ` NOT NULL,
	delivery ` + bigint + ` NOT NULL,
	reason TEXT NOT NULL DEFAULT '',
	requested_at ` + ts + ` NOT NULL
)`,
		`CREATE INDEX IF NOT EXISTS ` + i + `interrupt_executor ON ` + s.intr + ` (executor, command_id)`,
	}
}

func (s *SQLStore) tx(ctx context.Context, fn func(context.Context) error) error {
	if s.db.TxOf(ctx) != nil {
		return fn(ctx)
	}
	return s.db.Tx(ctx, fn)
}

func (s *SQLStore) afterCommit(ctx context.Context, fn func()) {
	if s.db.TxOf(ctx) == nil {
		fn()
		return
	}
	s.db.AfterCommit(ctx, func(context.Context) { fn() })
}

func (s *SQLStore) q(ctx context.Context) cask.Querier {
	if tx := s.db.TxOf(ctx); tx != nil {
		return tx
	}
	return s.db.Pool()
}

// rebind turns ? placeholders into $n on PostgreSQL.
func (s *SQLStore) rebind(query string) string {
	if !s.postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for _, c := range query {
		if c == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(c)
	}
	return b.String()
}

func (s *SQLStore) execSQL(ctx context.Context, op, query string, args ...any) (sql.Result, error) {
	res, err := s.q(ctx).ExecContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, errs.Wrap(err, "crew: "+op)
	}
	return res, nil
}

func (s *SQLStore) timeArg(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	if s.postgres {
		return t.UTC()
	}
	return t.UnixMicro()
}

func (s *SQLStore) boolArg(b bool) any {
	if s.postgres {
		return b
	}
	if b {
		return 1
	}
	return 0
}

func jsonArg(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, invalid("encode JSON: %v", err)
	}
	return string(b), nil
}

func rawArg(v jsontext.Value) any {
	if len(v) == 0 {
		return nil
	}
	return string(v)
}

// dbTime scans a TIMESTAMPTZ or a SQLite integer of microseconds.
type dbTime struct{ t *time.Time }

func (d dbTime) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*d.t = time.Time{}
	case time.Time:
		*d.t = v.UTC()
	case int64:
		*d.t = time.UnixMicro(v).UTC()
	default:
		return fmt.Errorf("crew: cannot scan %T into a time", src)
	}
	return nil
}

// dbBytes scans JSON into a byte slice from bytes or text.
type dbBytes struct{ b *[]byte }

func (d dbBytes) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*d.b = nil
	case []byte:
		*d.b = append([]byte(nil), v...)
	case string:
		*d.b = []byte(v)
	default:
		return fmt.Errorf("crew: cannot scan %T into JSON", src)
	}
	return nil
}

const execCols = "id, generation, open, draining, capabilities, info, leaving, opened_at, seen_at, closed_at"

type scanner interface{ Scan(dest ...any) error }

func scanExecutor(row scanner) (executor, error) {
	var e executor
	var caps []byte
	var info []byte
	err := row.Scan(&e.ID, &e.Generation, &e.Open, &e.Draining, dbBytes{&caps}, dbBytes{&info}, &e.Leaving,
		dbTime{&e.Opened}, dbTime{&e.Seen}, dbTime{&e.Closed})
	if err != nil {
		return e, err
	}
	if len(caps) != 0 {
		if err := json.Unmarshal(caps, &e.Capabilities); err != nil {
			return e, invalid("decode capabilities of %s: %v", e.ID, err)
		}
	}
	if len(info) != 0 {
		e.Info = jsontext.Value(info)
	}
	return e, nil
}

func (s *SQLStore) lockExecutor(ctx context.Context, id string, exclusive bool) (executor, bool, error) {
	lock := ""
	if s.postgres {
		lock = " FOR SHARE"
		if exclusive {
			lock = " FOR UPDATE"
		}
	}
	e, err := scanExecutor(s.q(ctx).QueryRowContext(ctx, s.rebind("SELECT "+execCols+" FROM "+s.exec+" WHERE id = ?"+lock), id))
	if errors.Is(err, sql.ErrNoRows) {
		return executor{}, false, nil
	}
	if err != nil {
		return executor{}, false, errs.Wrap(err, "crew: read executor")
	}
	return e, true, nil
}

func (s *SQLStore) reserve(ctx context.Context, id string) error {
	_, err := s.execSQL(ctx, "reserve executor", "INSERT INTO "+s.exec+" (id, generation, open, draining, leaving) "+
		"VALUES (?, 0, ?, ?, '') ON CONFLICT (id) DO NOTHING", id, s.boolArg(false), s.boolArg(false))
	return err
}

func (s *SQLStore) saveExecutor(ctx context.Context, e executor) error {
	caps, err := jsonArg(e.Capabilities)
	if err != nil {
		return err
	}
	if e.Capabilities == nil {
		caps = nil
	}
	_, err = s.execSQL(ctx, "save executor", "INSERT INTO "+s.exec+" ("+execCols+") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "+
		"ON CONFLICT (id) DO UPDATE SET generation = excluded.generation, open = excluded.open, "+
		"draining = excluded.draining, capabilities = excluded.capabilities, info = excluded.info, "+
		"leaving = excluded.leaving, opened_at = excluded.opened_at, seen_at = excluded.seen_at, "+
		"closed_at = excluded.closed_at",
		e.ID, e.Generation, s.boolArg(e.Open), s.boolArg(e.Draining), caps, rawArg(e.Info), e.Leaving,
		s.timeArg(e.Opened), s.timeArg(e.Seen), s.timeArg(e.Closed))
	return err
}

func (s *SQLStore) touch(ctx context.Context, id string, gen int64, seen time.Time) (bool, error) {
	res, err := s.execSQL(ctx, "touch executor", "UPDATE "+s.exec+" SET seen_at = ? WHERE id = ? AND generation = ? AND open = ?",
		s.timeArg(seen), id, gen, s.boolArg(true))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, errs.Wrap(err, "crew: touch executor")
	}
	return n == 1, nil
}

func (s *SQLStore) executors(ctx context.Context, after string, limit int) ([]executor, error) {
	rows, err := s.q(ctx).QueryContext(ctx, s.rebind("SELECT "+execCols+" FROM "+s.exec+" WHERE id > ? ORDER BY id LIMIT ?"), after, limit)
	if err != nil {
		return nil, errs.Wrap(err, "crew: list executors")
	}
	defer rows.Close()
	var out []executor
	for rows.Next() {
		e, err := scanExecutor(rows)
		if err != nil {
			return nil, errs.Wrap(err, "crew: list executors")
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, errs.Wrap(err, "crew: list executors")
	}
	return out, nil
}

const holdCols = "command_id, kind, executor, generation, delivery, state, since"

func scanHold(row scanner) (hold, error) {
	var h hold
	var st string
	err := row.Scan(&h.Command, &h.Kind, &h.Executor, &h.Generation, &h.Delivery, &st, dbTime{&h.Since})
	h.State = State(st)
	return h, err
}

func (s *SQLStore) hold(ctx context.Context, command string) (hold, bool, error) {
	h, err := scanHold(s.q(ctx).QueryRowContext(ctx, s.rebind("SELECT "+holdCols+" FROM "+s.holdT+" WHERE command_id = ?"), command))
	if errors.Is(err, sql.ErrNoRows) {
		return hold{}, false, nil
	}
	if err != nil {
		return hold{}, false, errs.Wrap(err, "crew: read hold")
	}
	return h, true, nil
}

func (s *SQLStore) holds(ctx context.Context, executor string) ([]hold, error) {
	rows, err := s.q(ctx).QueryContext(ctx, s.rebind("SELECT "+holdCols+" FROM "+s.holdT+" WHERE executor = ? ORDER BY command_id"), executor)
	if err != nil {
		return nil, errs.Wrap(err, "crew: list holds")
	}
	defer rows.Close()
	var out []hold
	for rows.Next() {
		h, err := scanHold(rows)
		if err != nil {
			return nil, errs.Wrap(err, "crew: list holds")
		}
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, errs.Wrap(err, "crew: list holds")
	}
	return out, nil
}

func (s *SQLStore) putHold(ctx context.Context, h hold) error {
	_, err := s.execSQL(ctx, "save hold", "INSERT INTO "+s.holdT+" ("+holdCols+") VALUES (?, ?, ?, ?, ?, ?, ?) "+
		"ON CONFLICT (command_id) DO UPDATE SET kind = excluded.kind, executor = excluded.executor, "+
		"generation = excluded.generation, delivery = excluded.delivery, state = excluded.state, since = excluded.since",
		h.Command, h.Kind, h.Executor, h.Generation, h.Delivery, string(h.State), s.timeArg(h.Since))
	return err
}

func (s *SQLStore) deleteHold(ctx context.Context, command string) (hold, bool, error) {
	h, ok, err := s.hold(ctx, command)
	if err != nil || !ok {
		return h, ok, err
	}
	_, err = s.execSQL(ctx, "delete hold", "DELETE FROM "+s.holdT+" WHERE command_id = ?", command)
	return h, err == nil, err
}

const intCols = "command_id, kind, executor, generation, delivery, reason, requested_at"

func (s *SQLStore) interrupts(ctx context.Context, executor string) ([]interrupt, error) {
	rows, err := s.q(ctx).QueryContext(ctx, s.rebind("SELECT "+intCols+" FROM "+s.intr+" WHERE executor = ? ORDER BY command_id"), executor)
	if err != nil {
		return nil, errs.Wrap(err, "crew: list interrupts")
	}
	defer rows.Close()
	var out []interrupt
	for rows.Next() {
		var i interrupt
		if err := rows.Scan(&i.Command, &i.Kind, &i.Executor, &i.Generation, &i.Delivery, &i.Reason, dbTime{&i.Requested}); err != nil {
			return nil, errs.Wrap(err, "crew: list interrupts")
		}
		out = append(out, i)
	}
	if err := rows.Err(); err != nil {
		return nil, errs.Wrap(err, "crew: list interrupts")
	}
	return out, nil
}

func (s *SQLStore) putInterrupt(ctx context.Context, i interrupt) error {
	_, err := s.execSQL(ctx, "save interrupt", "INSERT INTO "+s.intr+" ("+intCols+") VALUES (?, ?, ?, ?, ?, ?, ?) "+
		"ON CONFLICT (command_id) DO UPDATE SET kind = excluded.kind, executor = excluded.executor, "+
		"generation = excluded.generation, delivery = excluded.delivery, reason = excluded.reason, "+
		"requested_at = excluded.requested_at",
		i.Command, i.Kind, i.Executor, i.Generation, i.Delivery, i.Reason, s.timeArg(i.Requested))
	return err
}

func (s *SQLStore) deleteInterrupt(ctx context.Context, command string) error {
	_, err := s.execSQL(ctx, "delete interrupt", "DELETE FROM "+s.intr+" WHERE command_id = ?", command)
	return err
}
