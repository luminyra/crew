<img align="right" src="https://images.luminyra.dev/luminyra/github/crew/logo-v5.webp" alt="Two crossed wooden oars with red and amber blades." width="96" height="96">

# crew

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/crew.svg)](https://pkg.go.dev/github.com/luminyra/crew)
[![CI](https://github.com/luminyra/crew/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/crew/actions/workflows/ci.yml)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

crew sends commands to remote executors and gets their results back, the
way a crew carries out orders. An executor is a program that does work
for your backend somewhere else: a connector on a user's laptop, a runner
in a cloud sandbox, an agent on a build machine. It connects outbound to
the backend, says what it can do, and asks for work. crew delivers
commands to it and collects progress and results. Executors crash,
reconnect, restart in the middle of a command, and send the same request
twice. crew is built so that none of this confuses the backend.

- **Nothing lost.** A command is never deleted when it is handed out. It
  stays delivered until the executor acknowledges it, and then running
  until a result arrives. A crash at any point loses neither the command
  nor the result.
- **Fenced sessions.** Each executor has one live session at a time.
  Opening a session increments a generation stored in the database. A
  request from an older session gets `409 stale_session`, even after a
  backend restart.
- **Delivery numbers.** Every delivery of a command has a number. A result
  for an earlier delivery gets `409 stale_delivery`, so the late reply of
  a process that was replaced never overwrites a newer attempt.
- **Exactly-once results.** A result carries an ID. Sending it again,
  even from a new session after a reconnect, is answered as a duplicate.
  A different result for a finished command gets `409 finished`.
- **Per-kind policy.** An idempotent command whose executor was lost is
  queued again, up to a limit. Any other command becomes `unknown`, so it
  is never run twice behind your back.
- **Interrupts.** Cancel a command, and its executor hears about it on
  its next poll, or at once over a WebSocket. A result that arrives after
  the cancel never reopens the command.
- **Capability routing.** Send a command to one executor, or to any
  executor whose announced capabilities and versions meet its
  requirements.
- **Durable notices.** When a command finishes, a message is staged in
  your dove outbox in the same transaction, so the application learns
  every outcome even across crashes.
- **Plain transports.** HTTP long polling, which any client can speak, and
  an optional WebSocket mode for pushed interrupts. Both sit behind your
  gateway. A Go `Worker` implements the executor side, and the protocol is
  specified [below](#wire-protocol) for other languages.

crew is built on [tide](https://github.com/luminyra/tide): every command is
a tide process, and every change to it is a compare-and-set transition in
PostgreSQL.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/crew/cover.webp" alt="Two striped oars cross above a swirl of water." width="640"></p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [The model](#the-model) · [Guarantees](#guarantees)
- [Common tasks](#common-tasks) · [Wire protocol](#wire-protocol) · [The Go worker](#the-go-worker)
- [Storage](#storage) · [Observability](#observability) · [Limits](#limits) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use crew when your backend must get work done by programs it cannot call:
they sit behind NAT on a user's machine, or in sandboxes that come and go,
so they dial out to you. Typical commands are "run this tool", "abort
that session", "change the model", "check your status". The backend must
know, at any moment, which executor holds which command, and it must not
act twice on one outcome.

crew is generic. A command is a kind name and an opaque JSON payload; the
result is opaque JSON or an error code and message. What the commands
mean, who may send them and what happens with the results belong to your
application.

crew is not a message queue for fan-out, not a job scheduler with cron
schedules, and not a workflow engine. A command is one unit of work for
one executor. For a sequence of steps, drive them from your application,
or model them with tide.

## Install

```sh
go get github.com/luminyra/crew
```

crew requires Go 1.27 or later. It imports the standard library and the
Luminyra modules `tide`, `cask`, `dove`, `errs`, `resil`, `seal` (its
`pass` package) and `trans/ws`. It needs no third-party modules: the
database driver is yours.

## Getting started

The backend registers its command kinds and serves the executor API
behind the gateway:

```go
db, err := cask.Open("pgx", cfg.Database, cask.Config{Dialect: cask.Postgres})
box, err := outbox.New(db.Pool(), outbox.Config{Dialect: outbox.Postgres})
processes, err := tide.NewSQLStore(db, tide.SQLConfig{Outbox: box})
engine, err := tide.New(processes, tide.Config{Logger: logger})
store, err := crew.NewSQLStore(db, crew.SQLConfig{})

hub, err := crew.New(crew.Config{
	Engine: engine,
	Store:  store,
	Topic:  "crew.finished", // a crew.Notice per outcome, through the outbox
	Kinds: []crew.Kind{
		{Name: "tool.run", Requires: []crew.Requirement{{Name: "tools", MinVersion: "2.0"}}},
		{Name: "status.check", Idempotent: true, MaxAttempts: 3, Expiry: time.Minute},
	},
})

sched.Add(engine.SweepJob(2 * time.Second)) // ack timeouts, lease expiries, expiry
mux.Handle("/crew/", http.StripPrefix("/crew", hub.Handler(crew.HandlerConfig{})))
```

Add `processes.Schema()`, `store.Schema()` and `box.Schema()` to your
migrations. Where there are none, `processes.CreateTables(ctx)` and
`store.CreateTables(ctx)` run theirs.

The application enqueues commands, usually in the transaction that
records why:

```go
cmd, err := hub.Enqueue(ctx, crew.Enqueue{
	Kind:     "tool.run",
	Key:      requestID,    // idempotency key: a retry returns the same command
	Executor: "laptop-7",   // or empty: any executor with the capabilities
	Payload:  ToolRun{Tool: "grep", Args: args},
})
if errors.Is(err, crew.ErrDuplicate) {
	err = nil // cmd is the command enqueued the first time
}
```

It learns the outcome from the `crew.finished` topic, or reads it with
`hub.Get`. A Go executor is a few lines:

```go
w := &crew.Worker{
	URL:          "https://api.example.com/crew",
	Header:       http.Header{"Authorization": {"Bearer " + apiKey}},
	Capabilities: []crew.Capability{{Name: "tools", Version: "2.3.1"}},
	Concurrency:  4,
	WebSocket:    true,
	Handler: func(ctx context.Context, job *crew.Job) (any, error) {
		var run ToolRun
		if err := job.Decode(&run); err != nil {
			return nil, err
		}
		return runTool(ctx, run) // ctx ends if the backend cancels the command
	},
}
err := w.Run(ctx) // drains and closes the session when ctx ends
```

The runnable [examples](example_test.go) use the memory stores.

## The model

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/crew/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/crew/demo.webp" alt="The hub delivers command req-42 to laptop-7. The executor acknowledges it before running uptime and returns a load of 0.4." width="760"></a></p>

An **executor** is identified by an ID that your application issues, such
as the subject of its API key. The gateway authenticates it; crew reads
the ID from the request.

A **session** is one connection of one executor process. `Open` gives it
the next **generation** of that executor, stored in the database. There
is one live session per executor: opening a new one **fences** the
previous one, whose requests are refused from then on. A process that
reconnects opens a new session, and can **resume** the commands it is
still running.

A **kind** is a kind of command with its policy: whether it is
idempotent, how many attempts it gets, how long it may wait to start, and
which capabilities it requires. Each kind is a tide kind named `crew:`
plus its name.

A **command** moves through these states:

```text
             deliver                ack
  queued ──────────────▶ delivered ───────▶ running ──result──▶ succeeded | failed
    ▲  │                   │  ▲               │
    │  │ expiry            │  │ ack timeout,  │ lease lost: idempotent ──▶ queued (or failed
    │  ▼                   │  │ session ended │                            after MaxAttempts)
    │ expired              ▼  │               │ lease lost: otherwise  ──▶ unknown
    └──────────────────────queued             │
                                              ▼
  any state that is not final ──cancel──▶ canceled (the holder gets an interrupt)
  unknown ──Resolve──▶ succeeded | failed | queued;  a late result from its executor settles it too
```

| State | Meaning |
| --- | --- |
| `queued` | Waiting for an executor |
| `delivered` | Handed to a session, which has not acknowledged it |
| `running` | Acknowledged; the session holds a lease, renewed by its polls and heartbeats |
| `succeeded`, `failed` | Final, with the result's output or error |
| `canceled` | Final: the application canceled it |
| `expired` | Final: nobody started it before its deadline |
| `unknown` | Not idempotent, and its executor was lost while running it: it may or may not have happened |

A **delivery** hands a command to a session and increments its
**delivery number**. The executor sends the number back with every
request about the command. **Acknowledging** a delivery starts an
**attempt** and a lease. Executors must acknowledge before they cause any
effect: an unacknowledged command is delivered again when the ack timeout
passes or the session ends.

In tide's terms, a delivery is a claim that counts no attempt: the
executor takes the command's lease for `AckTimeout`, and the lease
generation is the delivery number. The acknowledgement continues that
lease as the execution's, under the same generation, and an ack timeout
is the delivery lease expiring. The executor ID is the lease owner; the
executor row tells its sessions apart.

## Guarantees

1. **No loss.** A command leaves `delivered` only through an
   acknowledgement, the ack timeout, the end of its session or a cancel,
   and leaves `running` only through a result, a lease expiry, the end of
   its session or a cancel. Every one of these is a transition in the
   database; none deletes anything.
2. **Fencing.** The executor row holds the current generation. `Open`
   locks it `FOR UPDATE` and increments it. Every other request locks it
   (`FOR SHARE` or `FOR UPDATE`) and checks the generation in the same
   transaction as its effect. A request racing a takeover is either
   applied before it, and then handled by it, or refused.
3. **Holder checks.** A request about a command must come from the
   current session of the executor that holds its tide lease, under the
   lease generation: the current delivery number. The same lease guards
   the running attempt.
4. **Idempotent requests.** A second acknowledgement of a delivery
   succeeds with `duplicate: true`. A result whose ID was accepted
   succeeds with `duplicate: true`, also from a later session of the same
   executor. An interrupt acknowledgement for an interrupt that is gone
   succeeds.
5. **Final means final.** A command in `succeeded`, `failed`, `canceled`
   or `expired` never changes. Requests about it get `409 finished` with
   its state.
6. **No silent re-execution.** A command that is not idempotent and was
   acknowledged is never delivered again by crew. If its executor is lost
   it becomes `unknown`, and only `Resolve`, or a result from the
   executor's current session for that delivery, moves it on.
7. **Durable notices.** With `Config.Topic` set, entering a final state
   or `unknown` stages a `Notice` in the transition's transaction. It is
   published if and only if the transition commits.
8. **Restarts.** Sessions, interrupts, leases and deadlines live in
   the database. A new hub on the same database continues every session
   and command, and its tide sweeper fires what came due meanwhile.

crew uses `Config.Now` for session times, and tide uses the engine's
clock for deadlines and leases. Give both the same clock, and keep
replicas' clocks within a fraction of the timeouts.

## Common tasks

### Choose a policy for each kind

| Field | Default | Effect |
| --- | --- | --- |
| `Idempotent` | false | A lost execution is queued again instead of becoming `unknown` |
| `MaxAttempts` | 3 | Executions of an idempotent command; after the last one is lost it fails with the reason `attempts exhausted` |
| `Expiry` | none | How long a command may wait to start. `Enqueue.Expires` overrides it per command |
| `Requires` | none | Capabilities every command of the kind needs |

Expiry bounds the wait for the first start. A command that returns to the
queue before it ran, after an ack timeout or the end of its session,
keeps its deadline. A command that ran and is queued again gets a fresh
`Expiry` window, or none if the kind has no `Expiry`. A command past its
deadline is never delivered; it stays `queued` until the tide sweeper
expires it.

### Route by capability

An executor announces capabilities when it opens a session: names and
optional versions. A command's requirements are its kind's plus
`Enqueue.Requires`. A requirement is met by a capability of that name
whose version is at least `MinVersion`; versions compare as dotted
numbers, so `1.10` is above `1.9`. A command with `Enqueue.Executor` goes
to that executor or a member of its configured group. Every recipient
must still meet the requirements.

Each kind delivers its oldest command first. When a poll asks for
several commands, the kinds take turns in `Config.Kinds` order, one
command each, until the poll is full or no kind has more for the
executor. So a backlog of one kind does not hold back the others, but
commands of different kinds are not delivered in strict enqueue order.
Versions are compared after the database query, over at most 100 queued
commands per claim. When that many in a row need versions the executor
lacks, the hub remembers where it stopped for that executor and kind, and
its next poll continues after them, starting from the oldest again once it
reaches the end. A long run of such commands delays the ones behind it by
a poll or a few, but never starves them.

### Share a target among trusted executors

Give every worker its own authenticated ID. Register members on each
hub they poll, before calling `crew.New`.

```go
cfg.SetExecutorGroup("render-1", "render")
cfg.SetExecutorGroup("render-2", "render")
// Enqueue with Executor: "render" on any replica.
```

Group names share the executor ID namespace. Reserve the group name in
`Identify` unless a worker with that exact ID should keep receiving work
during an upgrade. Bind membership from trusted server configuration.
An executor announcing a group name as a capability gains no access.
Each member has one group and can also receive commands sent to its own ID.

Members compete for the same durable commands as slots open. The target
stays in `Command.Executor`, and `Command.Holder` identifies the actual
worker. Its session owns the lease and receives interrupts. If that
worker disappears, another member can take an unacknowledged delivery
after its timeout. For acknowledged commands the kind's ordinary
idempotency and retry rules apply.

### Cancel a command

```go
cmd, err := hub.Cancel(ctx, "tool.run", id, "user pressed stop")
```

A queued command is canceled at once. A delivered or running one is
canceled too, and its session gets an interrupt: in the next poll
response, or pushed over the WebSocket. The executor stops the work and
then acknowledges the interrupt; a result it sends instead also counts. The
command stays `canceled` whatever arrives later. `canceled` does not say
that the work has stopped: the `interrupt.acked` event does. It does not
come while a handler ignores the cancellation, nor when the executor opened
a new session first, which drops the interrupt and reports the command as
`gone`. `Cancel` of a finished
command returns `ErrFinished` and the command as it is.

### Resolve unknown outcomes

```go
page, err := hub.List(ctx, "tool.run", crew.Query{States: []crew.State{crew.Unknown}})
// ask the external system what happened, then:
cmd, err := hub.Resolve(ctx, "tool.run", id, crew.Resolution{State: crew.Succeeded, Output: out})
// or crew.Failed, or crew.Queued to run it again
```

If the executor that ran the command reports its result through its
current session first, the result settles the command, and `Resolve`
returns `ErrFinished`.

### Drain an executor for an upgrade

`hub.Drain(ctx, executorID)` stops new deliveries to the executor's
current session. The session sees `draining: true` in its next poll or
heartbeat, finishes what it runs, closes with `leaving: "relaunch"`, and
the upgraded process opens a new session, which starts undrained. An
executor can drain itself with `POST /v1/drain`; the Go worker does on
shutdown.

### Watch executors

`hub.Executor(ctx, id)` and `hub.Executors(ctx, after, limit)` return the
generation, capabilities, info, last request time and whether the
session is open, online (a request within `HeartbeatTimeout`) and
draining, and the reason given when it closed.

### Consume notices

```go
var n crew.Notice
if err := json.Unmarshal(msg.Payload, &n); err != nil {
	return err
}
// n.ID, n.Kind, n.Key, n.State, n.Output, n.Error, n.Reason, n.Executor, n.Version
```

The message key is the command ID, and the headers `Crew-Kind` and
`Crew-State` repeat the kind and state. A relay may deliver a message
twice; deduplicate by `ID` and `Version`.

### Configure timeouts

| `Config` field | Default | Meaning |
| --- | --- | --- |
| `AckTimeout` | 30 s | A delivery not acknowledged by then returns to the queue |
| `LeaseTTL` | 1 min | A running command whose session is silent this long is lost |
| `HeartbeatTimeout` | 45 s | A session without requests this long is offline; also the WebSocket read timeout |
| `MaxPollWait` | 25 s | The longest a poll waits |
| `PollInterval` | 2 s | How often a waiting poll or WebSocket checks the database, for work enqueued on other replicas |
| `MaxBatch` | 32 | Commands per poll |

Keep `MaxPollWait < HeartbeatTimeout < LeaseTTL`. Polls and heartbeats
renew the leases of a session's running commands once less than half of
`LeaseTTL` is left. Run the tide sweeper at least every `PollInterval` or
so: it fires ack timeouts, lease expiries and expiry deadlines.

## Wire protocol

The handler from `hub.Handler` serves the paths below; mount it under any
prefix. Every request is authenticated upstream. By default the handler
reads the executor ID from the `seal/pass` identity in the request
context, which `pass.Verifier` sets behind the quay gateway, and requires
`Identity-Auth-Method: api_key`; the executor ID is `Identity-Subject`.
Set `HandlerConfig.Identify` for anything else.

Bodies are JSON, UTF-8, at most 1 MiB (`HandlerConfig.MaxBodyBytes`).
Responses are `200` with a JSON body, or an error. Unknown fields are
ignored, so later versions can add fields. Times are RFC 3339 strings,
durations integer milliseconds.

Every request except opening a session carries the session generation in
the `Crew-Generation` header. The WebSocket upgrade also accepts it as the
`generation` query parameter, for clients that cannot set headers.

### Endpoints

| Request | Body | Response |
| --- | --- | --- |
| `POST /v1/sessions` | `Open` | `Opened` |
| `POST /v1/poll` | `{"max": 4, "wait_ms": 25000}` | `Batch` |
| `POST /v1/ack` | `Ref` | `{"duplicate": false}` |
| `POST /v1/progress` | `Ref` + `"progress": <any JSON>` | `{}` |
| `POST /v1/result` | `Result` | `{"duplicate": false}` |
| `POST /v1/interrupt-ack` | `Ref` | `{}` |
| `POST /v1/heartbeat` | `{}` | `{"draining": false}` |
| `POST /v1/drain` | `{}` | `{"draining": true}` |
| `POST /v1/close` | `{"leaving": "relaunch"}` | `{}` |
| `GET /v1/connect` | WebSocket upgrade | see [WebSocket mode](#websocket-mode) |

### Shapes

```jsonc
// Open
{
  "capabilities": [{"name": "tools", "version": "2.3.1"}],   // replaces the previous list
  "info": {"version": "8.1.0", "host": "dell32"},           // opaque, shown to the application
  "resume": [{"kind": "tool.run", "id": "0193…", "delivery": 2}]  // commands this process still runs
}

// Opened
{
  "generation": 7,              // send as Crew-Generation from now on
  "fenced": 6,                  // the open session this one replaced, or absent
  "resumed": [{"kind": "tool.run", "id": "0193…", "delivery": 2}],  // now held by this session
  "gone": [],                   // listed in resume but not held any more: stop them, drop their results
  "lease_ttl_ms": 60000,
  "heartbeat_timeout_ms": 45000,
  "max_poll_wait_ms": 25000
}

// Batch
{
  "commands": [{
    "kind": "tool.run",
    "id": "0193…",              // stable across deliveries
    "key": "req-42",            // the application's idempotency key
    "delivery": 1,              // send back with every request about it
    "attempt": 1,               // the execution that acknowledging starts
    "payload": {"tool": "grep"},
    "expires": "2026-12-15T09:01:00Z"  // start deadline, if any
  }],
  "interrupts": [{"kind": "tool.run", "id": "0192…", "delivery": 1, "reason": "user pressed stop"}],
  "draining": false
}

// Ref
{"kind": "tool.run", "id": "0193…", "delivery": 1}

// Result
{
  "kind": "tool.run", "id": "0193…", "delivery": 1,
  "result_id": "9f2c…",         // generated once per execution, reused on every retry
  "state": "succeeded",         // or "failed"
  "output": {"matches": 3},     // any JSON, optional
  "error": {"code": "exit_status", "message": "exit 2"}  // for "failed", optional
}
```

`max` is how many more commands the executor can start now; with `0` the
poll only waits for interrupts and renews the session. `wait_ms` is capped
at `max_poll_wait_ms`; the poll returns as soon as it has commands or
interrupts, or the draining flag changes.

A batch repeats the commands delivered to this session that it has not
acknowledged yet, in case a response was lost. Interrupts repeat until
acknowledged. Deduplicate both by `id` and `delivery`. Acknowledge an
interrupt when the command has stopped, or at once if the executor does not
have it. Until then every poll returns at once with the interrupt: keep
polling, but wait about a second between polls that bring nothing new.

### Errors

```json
{"error": {"code": "finished", "message": "the command has already finished", "state": "canceled"}}
```

| Status | Code | Meaning | What the executor does |
| --- | --- | --- | --- |
| 400 | `invalid` | Malformed body, unknown kind, bad argument | Fix the request; do not retry it as is |
| 401 | `unauthenticated` | No executor identity | Check credentials |
| 404 | `not_found` | No such command | Drop it |
| 409 | `stale_session` | The generation is not the current open session | Open a new session, resuming what still runs |
| 409 | `stale_delivery` | The session does not hold the command under that delivery | Stop it and drop its result |
| 409 | `finished` | The command already ended; `state` says how | Stop it; the outcome stands |
| 5xx, network error | `internal` or none | Try again | Retry with backoff; requests are idempotent |

### Sequences

A command from delivery to result, over long polling:

```text
executor                                   hub
   │ POST /v1/sessions {capabilities}       │
   │──────────────────────────────────────▶ │ generation 7, fences 6
   │ ◀────────────────────── {generation:7} │
   │ POST /v1/poll {max:4, wait_ms:25000}   │
   │──────────────────────────────────────▶ │ waits for work
   │ ◀──── {commands:[{id:A, delivery:1}]}  │ A: queued → delivered
   │ POST /v1/ack {A, delivery:1}           │
   │──────────────────────────────────────▶ │ A: delivered → running, lease
   │ POST /v1/poll {max:3}  (keeps polling) │ every poll renews the leases
   │ POST /v1/progress {A, 1, progress}     │
   │ POST /v1/result {A, 1, result_id:R}    │
   │──────────────────────────────────────▶ │ A: running → succeeded, notice staged
   │ ◀────────────────── {duplicate:false}  │
   │ (response lost; send it again)         │
   │ POST /v1/result {A, 1, result_id:R}    │
   │ ◀─────────────────── {duplicate:true}  │
```

A crash after the command was handed out:

```text
process 1                     hub                         process 2
   │ poll → {A, delivery:1}    │                              │
   ✗ dies before ack           │                              │
                               │ ack timeout: A → queued      │
                               │ ◀──────────── POST /v1/sessions (generation 2)
                               │ ◀──────────── POST /v1/poll
                               │ ──── {A, delivery:2} ───────▶│
```

Had process 1 acknowledged A, process 2's new session would have
released it at once: queued again if the kind is idempotent, `unknown`
otherwise.

A reconnect that keeps running work, and a stale process:

```text
process (gen 3, running A delivery 1)     hub
   │ network drops; polls fail            │
   │ POST /v1/sessions {resume:[A,1]}     │
   │────────────────────────────────────▶ │ generation 4, A moves to it
   │ ◀────────── {generation:4, resumed:[A]}
   │ POST /v1/result {A,1} Crew-Generation: 4 → 200
   │
old process (gen 3) still alive somewhere:
   │ POST /v1/result {A,1} Crew-Generation: 3 → 409 stale_session
```

A cancel:

```text
application         hub                                  executor
   │ Cancel(A) ────▶ │ A → canceled, interrupt for A       │
                     │ ─── poll response / push ─────────▶ │ {interrupts:[A]}
                     │                                     │ stops A
                     │ ◀──────── POST /v1/interrupt-ack {A}│ A has stopped
                     │ ◀──────── POST /v1/result {A} ──────│ (if it finished anyway)
                     │ ── 409 finished, state: canceled ──▶│
```

### Session rules

- Open a session when the process starts and whenever a request gets
  `409 stale_session`. Resume the commands this process is still
  running; stop those reported as `gone`.
- Keep polling. Polls are the heartbeat: a session that sends nothing for
  `heartbeat_timeout_ms` is offline, and its running commands are lost
  after `lease_ttl_ms`. A process that cannot poll for a while sends
  `POST /v1/heartbeat`.
- Acknowledge a command before acting on it. Generate a result ID once
  per execution, keep it with the result, and retry the result request
  until it is answered `200` or `409`.
- To stop, send `POST /v1/drain`, finish or abandon the running commands,
  and send `POST /v1/close` with `leaving` set to why, such as `"stop"` or
  `"relaunch"`. Closing returns unacknowledged commands to the queue at
  once. Running commands keep their lease, so a relaunched process can
  resume them; otherwise the lease runs out and the kind's policy
  applies.

### WebSocket mode

After opening a session over HTTP, an executor can upgrade
`GET /v1/connect` with `Crew-Generation` (or `?generation=7`). The hub
then pushes interrupts and the draining flag as soon as they change, and
commands as soon as they are available for a pending pull. The
connection is refused with the usual JSON error if the session is stale.

Every message is a JSON text frame. The executor sends:

```jsonc
{"op": "pull", "max": 4}                                          // like a poll: answered by a batch with commands
{"op": "ack", "ref": "17", "body": {"kind": "…", "id": "…", "delivery": 1}}
{"op": "progress" | "result" | "interrupt-ack" | "heartbeat" | "drain" | "close", "ref": "18", "body": {…}}
```

`body` is the HTTP request body of the operation of that name. The hub
sends:

```jsonc
{"op": "batch", "commands": [...], "interrupts": [...], "draining": false}  // any field may be absent
{"op": "reply", "ref": "17", "body": {"duplicate": false}}                  // success
{"op": "reply", "ref": "18", "error": {"code": "finished", "message": "…", "state": "canceled"}}
{"op": "error", "error": {"code": "stale_session", "message": "…"}}         // then it closes
```

- The first message is a batch with the current draining flag.
- A pull stays pending until the hub sends commands for it; a new pull
  replaces it. Send a new pull after each batch with commands.
- Interrupts are pushed once per connection; acknowledge each when its
  command has stopped.
- The executor must send something at least every
  `heartbeat_timeout_ms`, such as a pull or a heartbeat; the hub closes a
  silent connection. While the connection is open, the hub counts it as
  the session's heartbeat.
- When a newer session fences this one, the hub sends an `error` with
  `stale_session` and closes with code `4409`. Open a new session.
- After `close`, the hub replies and closes with code `1000`.

## The Go worker

`crew.Worker` implements the executor side:

- it opens a session announcing `Capabilities` and `Info`, and resumes
  the commands it still runs after a reconnect;
- it polls with `max` set to its free slots out of `Concurrency`, over
  HTTP or, with `WebSocket`, over a WebSocket. A handler uses its slot until
  it returns, even when the hub canceled the command or took it away;
- it acknowledges each command before calling `Handler`, at most once per
  delivery;
- it cancels a job's context with cause `crew.ErrInterrupted` when an
  interrupt arrives, and acknowledges the interrupt once the handler
  returned, or at once if it does not have the command. Until then it goes
  on polling, over HTTP at most once a second when only that interrupt comes
  back. A handler that ignores its context keeps its slot and leaves the
  interrupt unacknowledged;
- it reports the handler's output, or its error as `failed` with the code
  of a returned `*crew.Error`, or the error's `errs.Code`, or `error`;
- it retries results with backoff until the hub answers, across
  reconnects, and drops them on `409`;
- it reconnects with `Backoff` (resil delays) after failures and fencing;
- when `Run`'s context ends, it drains, waits up to `DrainTimeout` for
  running jobs and their results, and closes the session with `leaving:
  "stop"`. Jobs still running then are abandoned: their context is
  canceled, no result is sent, and the hub's lease policy applies. `Run`
  waits up to `DrainTimeout` again, at most 5 seconds, for those handlers
  to return, and then returns even if one ignores its context.

`job.Progress(ctx, v)` reports progress; `job.Decode(&v)` decodes the
payload. A handler panic fails the command with code `panic`.

### Recover a finished result after the executor restarts

Set `Worker.Results` to journal a completed result before sending it to the hub.
For example, the executor can keep its pending results under a private state directory.

```go
results, err := crew.NewFileResultStore(stateDir, hubOrigin+"|"+appID+"|"+machineID)
if err != nil {
    return err
}
worker.Results = results
return worker.Run(ctx)
```

Use a distinct scope per hub, application and authenticated executor, and run one
worker per scope. The file store creates an owner-only subdirectory under a trusted
parent on local disk. Results and error messages are stored in plaintext. Use a
different `ResultStore` if the application requires encryption or an audit record.
Never put a credential in the scope.

On startup the worker offers the saved command kind, ID and delivery number to
the hub. If the hub resumes that delivery, the worker sends its original result
ID, state and output without calling the handler. The worker retires the record
after confirmation. If the hub replies `gone` or permanently refuses that result,
the worker retires it with `confirmed=false`. The application can query the hub
to distinguish a previously accepted result from a canceled or unknown command.
A malformed journal or incomplete resume reply stops recovery.

Storage failure prevents a new report from being sent until the worker can
record it. The worker logs a failed removal and offers the record at the next
restart. A process exit before saving the outcome still requires the hub's
normal lease handling and any application-specific reconciliation. Recovery
does not restart an in-flight handler or repeat its external actions.

## Storage

`crew.NewSQLStore(db, crew.SQLConfig{})` uses the cask DB that tide's SQL
store uses, so crew's rows and the commands change in one transaction.
`store.Schema()` returns `CREATE ... IF NOT EXISTS` statements for two
tables, prefixed `crew_` by default (`SQLConfig.Prefix`, optionally with
a schema):

| Table | Rows |
| --- | --- |
| `crew_executor` | One per executor: generation, open, draining, capabilities, info, times |
| `crew_interrupt` | One per interrupt not yet acknowledged |

The commands themselves are rows of tide's table. Their tide lease records
which executor holds each delivered or running command, under which
delivery number; tide's `labels` column holds the names of the
capabilities a command requires. crew writes an interrupt from tide's
`OnEntry` hook when a held command is canceled, inside the transition.

PostgreSQL is the production target. SQLite works with one connection,
for tests and single-node programs. `crew.NewMemoryStore`, with
`tide.NewMemoryStore`, suits unit tests; its transactions do not roll
back.

### Retention

Finished commands stay in tide's table; delete old ones as tide's README
describes. Executor rows stay until you delete them.

JSON is stored as `JSONB` on PostgreSQL, which normalizes it: payloads,
progress and output come back equal in meaning, compacted, with object
keys possibly reordered.

## Observability

`Config.Observe` is called after each committed event: sessions opened,
fenced, closed and draining; commands enqueued, delivered, acknowledged,
finished, released and canceled; interrupts acknowledged; and requests
refused as stale or finished, with the error. Use it for metrics, traces
and audit logs; a panic in it is recovered and logged. tide's own
`Config.Observe` reports every transition of every command. `Config.Logger`
gets failures that cannot be returned; it is a plain `*slog.Logger`, so sl
handlers apply. crew does not import OpenTelemetry.

## Limits

- Routing by capability runs in the delivery's claim query: the target
  (the executor or "any") and the capability names are SQL conditions,
  and only the minimum versions are checked in Go, over at most 100
  candidates per kind and claim (tide's `Filter.Scan`). A backlog of more
  than that whose versions no online executor meets can hide newer
  runnable commands of the kind. Prefer separate kinds, or capability
  names, for disjoint executor pools.
- Work enqueued on another replica reaches waiting polls within
  `PollInterval`; work enqueued through the same `Hub` wakes them at once. A
  command for one executor wakes only that executor's polls; a command for
  anyone wakes every waiting poll of the `Hub`.
- Each poll is a database transaction that locks the executor row. A
  waiting poll or WebSocket repeats it every `PollInterval`.
- Kinds are named per `Hub`; every replica must register the same kinds.
- MySQL is not supported, as in tide.

## API at a glance

| Task | API |
| --- | --- |
| Set up | `New`, `Config`, `Kind`, `Requirement`, `NewSQLStore`, `SQLConfig`, `SQLStore.Schema`, `SQLStore.CreateTables`, `NewMemoryStore` |
| Send and track commands | `Hub.Enqueue`, `Enqueue`, `Hub.Get`, `Hub.ByKey`, `Hub.List`, `Query`, `Page`, `Command`, `State` |
| Control | `Hub.Cancel`, `Hub.Resolve`, `Resolution`, `Hub.Drain` |
| Executors | `Hub.Executor`, `Hub.Executors`, `Executor`, `Capability`, `CompareVersions` |
| Serve executors | `Hub.Handler`, `HandlerConfig`, `Identify`, `SealIdentity`, `HeaderGeneration`, `Code*`, `CloseStaleSession` |
| Executor operations, for custom transports | `Hub.Open`, `Hub.Poll`, `Hub.Ack`, `Hub.Progress`, `Hub.Finish`, `Hub.AckInterrupt`, `Hub.Heartbeat`, `Hub.DrainSession`, `Hub.Close`, `Session`, `Ref`, `Open`, `Opened`, `Batch`, `Assignment`, `Interrupt`, `Result`, `Status` |
| Run an executor in Go | `Worker`, `Handler`, `Job`, `Error` |
| Learn outcomes | `Config.Topic`, `Notice`, `Config.Observe`, `Event` |
| Errors | `ErrStaleSession`, `ErrStaleDelivery`, `ErrFinished`, `FinishedState`, `ErrDuplicate`, `ErrNotFound`, `ErrInvalid`, `ErrUnauthenticated`, `ErrInterrupted` |
| Test a store | `crewtest.Run` |

## Development

`make check` checks formatting and module metadata, vets both modules,
checks `go fix`, and runs shuffled race tests. It enforces 95% statement
coverage of the root package, counting the integration module. The
`crewtest` package holds the conformance suite, which runs on the memory
stores and, in the `integration` module, on SQLite.

`make integration` starts a disposable PostgreSQL 18.7 container and runs
the suite there, plus:

- the Go worker over long polling and WebSocket through a restart of the
  hub on the same database;
- two replicas racing to deliver one queue to six executors, with every
  command delivered once;
- a result racing the takeover of its session, which either lands before
  the takeover or is refused.

## Versioning

crew follows [semantic versioning](https://semver.org/). Minor releases
before v1.0 may change the API and the wire protocol. Changes are listed
in the [changelog](CHANGELOG.md).

crew is released under the [MIT License](LICENSE).
