# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
