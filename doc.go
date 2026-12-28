// Package crew is a remote-executor protocol: executors, such as a desktop
// connector on a user's machine or a cloud sandbox runner, connect
// outbound to a backend, announce their capabilities, receive commands,
// and report progress and results. The backend is never confused by stale
// executors, duplicate acknowledgements, reconnects or restarts.
//
// Every command is a github.com/luminyra/tide process: queued, delivered
// to one executor session, running under a lease once acknowledged, and
// then succeeded, failed, canceled or expired. A lost execution is queued
// again when its [Kind] is idempotent and becomes Unknown otherwise, for
// the application to resolve. A worker can journal a finished result with
// [ResultStore] for resumption after the executor process restarts.
//
// Each executor has one live session. Opening a session increments a
// generation stored in the database and fences the previous session: its
// requests fail with [ErrStaleSession]. Every delivery has a number too,
// so a result for an earlier delivery fails with [ErrStaleDelivery].
//
// The [Hub] is the backend. [Hub.Handler] serves the executor protocol over
// HTTP long polling and WebSocket, behind a gateway that authenticates the
// executor. [Worker] is the executor side for Go programs. The README
// specifies the wire protocol for executors in other languages.
//
// [NewSQLStore] keeps crew's rows next to tide's table in PostgreSQL;
// [NewMemoryStore] keeps them in memory, for tests.
package crew
