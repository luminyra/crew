# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.3] - 2026-12-31

Released as `v0.6.3`.

### Fixed

- The worker acknowledges an interrupt once the handler has returned, not when it cancels the handler's context, so `interrupt.acked` means that the command stopped. It acknowledges at once an interrupt for a command it does not have.
- A handler uses its slot until it returns, also when a new session reports its command as gone or the hub delivers the command again. Before, the worker could run more than `Concurrency` handlers.

## [0.6.2] - 2026-12-29

Released as `v0.6.2`.

### Changed

- Narrow lease scans on polls and heartbeats using Tide expiry filtering.

### Fixed

- Stop scanning lease pages when the session request is canceled.

## [0.6.1] - 2026-12-29

Released as `v0.6.1`.

### Dependencies

- [`crew`](https://github.com/luminyra/crew/compare/v0.6.0...v0.6.1) updates its Go module dependencies, including `cask v0.8.1`, `dove v0.6.0`, `resil v0.8.1`, `seal v0.11.0`.

## [0.6.0] - 2026-12-29

Released as `v0.6.0`.

### Added

- Optional `Worker.Results` and `NewFileResultStore` recover unconfirmed handler results after a process restart. The worker resends the original result only for a delivery the hub still grants it.

## [0.5.0] - 2026-12-27

Released as `v0.5.0`.

### Added

- `Config.SetExecutorGroup` grants selected workers access to the same durable command target. Membership comes from the hub, and each delivery keeps its individual executor and lease.

### Fixed

- A worker at capacity now requests work as soon as a slot opens, even while a long poll or WebSocket pull is waiting for interrupts.

## [0.4.0] - 2026-12-23

Released as `v0.4.0`.

### Added

- `SQLStore.CreateTables` creates the tables and indexes that do not exist, in the transaction in its context if there is one, for programs that do not add `Schema` to their migrations.

### Changed

- `SQLStore` reads rows with cask's `Get` and `List`, so cask's hooks, such as the tracing of obs/otelcask, see the statements, and reads outside a transaction follow `cask.DB.OnReplica`. A row whose capabilities do not decode is an internal error instead of `ErrInvalid`.
- Requires cask v0.8.0, for `cask.Time`.
- A command for one executor, its cancellation, a new session and a drain wake only the waiting polls of that executor, instead of every poll and WebSocket on the hub. With 50 executors waiting, a command for one costs 12 statements instead of 355, and opening a session 14 instead of 155. A command for anyone still wakes them all.
- `Close` ends the waiting polls of the session at once, instead of at the next `PollInterval`.
- Requires resil v0.7.2, whose `Retry.Wait` paces the worker's reconnects.

## [0.3.2] - 2026-12-20

Released as `v0.3.2`.

### Fixed

- `Worker.Run` no longer hangs when a handler ignores its context: after `DrainTimeout` it cancels the jobs and waits at most `DrainTimeout` again (capped at 5 seconds) for handlers to return, then closes the session and returns. A fatal error waits the same bounded time.
- Delivery no longer starves commands behind more than 100 queued commands whose version requirements an executor does not meet: the hub keeps a per-executor cursor (tide v0.4.0 `Filter.After` and `ScanError`) and continues after them on the next poll.
- A late result that settles an `Unknown` command now emits `CommandFinished` to `Config.Observe`.
- Over a WebSocket, the Go worker drops the pending reply of a request it failed to send, and hub errors carry the HTTP status the long-poll API would have answered (404, 400, 401 or 500) instead of always 409.

### Changed

- Requires tide v0.4.0.
- Result IDs use `crypto/rand.Text`; defaults use `cmp.Or`.

## [0.3.1] - 2026-12-18

Released as `v0.3.1`.

### Changed

- The SQL store uses cask v0.6.0's dialect helpers (`Dialect.Rebind`, `Dialect.TimeArg`, `ScanTime`, `Dialect.Is`) instead of its own copies; stored data is unchanged.

## [0.3.0] - 2026-12-15

Released as `v0.3.0`.

### Removed

- **Breaking:** `SQLStore.Upgrade`. Requires tide v0.3.0. `Schema` creates the current tables; until 1.0 there are no upgrade paths between versions, so recreate tables made by an earlier version.

## [0.2.0] - 2026-12-15

Released as `v0.2.0`.

Requires tide v0.2.0. The wire protocol and the `Hub` API are unchanged except as noted; see "Upgrade from v0.1" in the README before upgrading a database.

### Added

- `SQLStore.Upgrade` returns the statements that upgrade v0.1 tables.

### Changed

- A delivery is a tide claim that counts no attempt, with `AckTimeout` as its lease; the acknowledgement continues that lease, and the delivery number is the lease generation. An ack timeout is the delivery lease expiring.
- Polls claim queued commands with tide's filtered claims: the target and the required capability names are part of the claim query (commands store their requirement names as tide labels), and minimum versions are checked in Go. Each kind delivers its oldest command first and the kinds take turns within a poll, instead of strict oldest-first across kinds.
- A command past its start deadline is no longer expired by the poll that finds it: it is skipped, and stays `queued` until the tide sweeper expires it.
- Session ends release commands with `Leased` tide events, conditional on the executor's lease.
- `crew_interrupt` has no `generation` column; a new session drops the interrupts of the previous one as before.

### Removed

- The `crew_hold` table: tide's lease owner records which executor holds a command (`Query.LeaseOwner`).
- `Config.ScanLimit`.

### Fixed

- A command that the sweeper returned to the queue after an ack timeout got a fresh `Expiry` window; it now keeps its start deadline, as on the other ways back to the queue (`Spec.DeadlineFor`).

## [0.1.0] - 2026-12-15

Released as `v0.1.0`.

### Added

- `Hub`, configured with command `Kind`s (idempotent, attempts, expiry, required capabilities), runs every command as a tide process: queued, delivered, running under a lease, then succeeded, failed, canceled, expired or unknown.
- Executor sessions with a generation persisted per executor: `Hub.Open` fences the previous session, resumes the commands the new process still runs and releases the others per their kind.
- Delivery numbers, acknowledgements before execution, ack timeouts and lease renewal by polls and heartbeats; nothing is deleted on delivery.
- `Hub.Enqueue` with idempotency keys, targeting one executor or routing by capability and minimum version; `Get`, `ByKey`, `List`, `Cancel` with interrupts, `Resolve` for unknown outcomes, `Drain`, `Executor` and `Executors`.
- Results identified by ID, acknowledged idempotently, refused with `ErrFinished` after a cancel, and settling unknown outcomes when they come from the executor that ran the command.
- `Notice`s staged in the dove outbox on `Config.Topic` in the transition's transaction, and `Config.Observe` events.
- `Hub.Handler`: the executor protocol over HTTP long polling and over WebSocket (trans/ws), reading the executor from the seal/pass identity by default, with typed `409` error codes.
- `Worker`: the executor side in Go, with concurrency, interrupts, result retries, reconnection with resil backoff, resume and graceful drain.
- `NewSQLStore` for PostgreSQL and SQLite on the cask DB of tide's SQL store, `NewMemoryStore`, and the `crewtest` conformance suite.
