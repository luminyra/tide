<img align="right" src="https://images.luminyra.dev/luminyra/github/tide/logo-v5.webp" alt="A wave curls inside a wooden hourglass." width="96" height="96">

# tide

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/tide.svg)](https://pkg.go.dev/github.com/luminyra/tide)
[![CI](https://github.com/luminyra/tide/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/tide/actions/workflows/ci.yml)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

tide runs durable processes that wait. A process waits for a human decision,
such as an approval, a confirmation or a vote. It waits for an execution to
finish, such as a tool run on a remote worker. Or it waits for a time, such
as a reminder or a follow-up. Then it resumes, the way the tide goes out and
always comes back. Each process is one row in your database, and every
change to it is a compare-and-set transition. A decision and a timeout, or
two executors, can race, and only one of them wins.

- **Typed state machines.** A `Spec[T]` names the states and the allowed
  transitions, and tide checks it when you register it. The process data is
  your Go type, stored as JSON.
- **Races decided in the database.** Every transition locks the row and
  checks the state and the version. The loser gets a typed error with the
  process as it is now.
- **Execution leases.** Claims carry an owner, an expiry and a generation
  that goes up with every claim. A late result from an old executor never
  overwrites a newer attempt.
- **Unknown outcomes.** A lost executor can move the process to a reconcile
  state. The process keeps the external request ID there, and nothing runs
  it again by itself.
- **One transaction.** A transition can stage dove/outbox messages and your
  own rows in the same transaction. It joins your cask transaction or your
  `*sql.Tx`.
- **Restart-safe timeouts.** Deadlines live in the row. Any replica's
  sweeper fires them, including one started after a crash.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/tide/cover.webp" alt="Drops fall into a curling wave in a brass hourglass." width="640"></p>

## Contents

- [When to use it](#when-to-use-it) · [What it is not](#what-it-is-not) · [Install](#install) · [Getting started](#getting-started)
- [The model](#the-model) · [Guarantees](#guarantees)
- [Wait for a decision](#wait-for-a-decision) · [Wait for an execution](#wait-for-an-execution) · [Wait for a time](#wait-for-a-time)
- [Transactions and the outbox](#transactions-and-the-outbox) · [Sweeping](#sweeping) · [Listing](#listing) · [Errors](#errors)
- [Storage](#storage) · [Observability](#observability) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use tide when something has a state, waits, and may time out, and the wait
must survive a restart:

- An action needs approval, the approval expires after a day, and two
  approvers might press the button at once.
- A command runs on a remote executor that can die halfway, and the side
  effect it causes may or may not have happened.
- A follow-up must go out in three days unless the customer answers first.

Libraries build on it too. A tool server can back its "needs approval"
outcome with a tide process, and a remote-executor protocol can back its
execution leases with one.

## What it is not

tide is not Temporal, Cadence or a workflow engine. It does not replay
workflow code or record an event history. It has no DAGs, no parallel
branches, no child workflows and no visual editor. A process is a state
machine whose current state is stored. Your code drives it with signals,
and the sweeper drives it with deadlines and lease expiries. Sequential
steps, waits, timeouts, cancellation and resumption are all it does. When
you need more, model each step as a state, or use a workflow engine.

## Install

```sh
go get github.com/luminyra/tide
```

tide requires Go 1.27 or later. The module imports the standard library and
the Luminyra modules `cask`, `dove`, `errs` and `tick`. It needs no
third-party modules: the database driver is yours.

## Getting started

An approval waits up to 24 hours for a decision. Approving it dispatches the
action through the outbox:

```go
type Approval struct {
	Action   string `json:"action"`
	Approver string `json:"approver,omitempty"`
}

var approvalSpec = tide.Spec[Approval]{
	Kind:     "approval",
	States:   []tide.State{"pending", "approved", "rejected", "expired"},
	Initial:  "pending",
	Final:    []tide.State{"approved", "rejected", "expired"},
	Timeouts: map[tide.State]time.Duration{"pending": 24 * time.Hour},
	Events: []tide.Event{
		{Name: "approve", From: []tide.State{"pending"}, To: "approved"},
		{Name: "reject", From: []tide.State{"pending"}, To: "rejected"},
		{Name: "expire", From: []tide.State{"pending"}, To: "expired", On: tide.Deadline},
	},
}

db, err := cask.Open("pgx", cfg.Database, cask.Config{Dialect: cask.Postgres})
box, err := outbox.New(db.Pool(), outbox.Config{Dialect: outbox.Postgres})
store, err := tide.NewSQLStore(db, tide.SQLConfig{Outbox: box})
engine, err := tide.New(store, tide.Config{Logger: logger})
approvals, err := tide.Register(engine, approvalSpec)

sched.Add(engine.SweepJob(5 * time.Second)) // fires due deadlines

// A request comes in: start once per request ID.
p, err := approvals.Start(ctx, tide.Start[Approval]{
	Key:     requestID,
	Subject: approverID,
	Data:    Approval{Action: "deploy"},
})
if errors.Is(err, tide.ErrDuplicate) {
	err = nil // a retry of the same request: p is the existing process
}

// The approver decides.
p, err = approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{
	Update:   func(a *Approval) error { a.Approver = approverID; return nil },
	Messages: []dove.Message{{Topic: "deploy.dispatch", Key: p.ID, Payload: body}},
})
switch {
case errors.Is(err, tide.ErrDuplicate):
	// Someone already approved it.
case errors.Is(err, tide.ErrFinished):
	// It expired or was rejected first. p.State says which.
}
```

Apply `store.Schema()` and `box.Schema()` once, in a migration or at
startup. The runnable [examples](example_test.go) use the memory store.

## The model

A **kind** is a `Spec[T]` registered on an engine. A **process** is an
instance of a kind. It is one row with these fields:

| Field | Meaning |
| --- | --- |
| `ID` | A time-ordered UUIDv7, unless `Start.ID` gives one |
| `Kind`, `Key` | The kind name, and the idempotency key, unique within the kind |
| `Subject` | Optional: whom or what the process concerns, for listing |
| `State`, `Event` | The current state, and the last event applied |
| `Version` | Goes up with every write |
| `Data` | Your `T`, stored as JSON |
| `Deadline` | When the state's Deadline event fires; zero means none |
| `Lease` | `Owner`, `Generation` and `Expires` of the current execution lease |
| `Attempts` | How many times the process was claimed |
| `Progress` | The last reported progress, as JSON |
| `ExternalID`, `Checkpoint` | The external request and the last confirmed point, for reconciliation |
| `Result`, `Reason` | The result as JSON, and why the process ended |
| `Created`, `Updated`, `Ended` | Timestamps; `Ended` is set when a final state is entered |

A spec lists every **state**. It names the **initial** state, which `Start`
enters. It names the **final** states, which end the process for good. It
names the **reconcile** states, where an outcome is unknown. And it names
the **canceled** state, which `Cancel` enters. Each **event** moves a
process from one of its `From` states to its `To` state. Its `On` field
says what fires it:

| Trigger | Fired by | Typical use |
| --- | --- | --- |
| `Signal` (default) | `Kind.Fire`, `Kind.Claim`, `Kind.ClaimNext` | decisions, results, resolutions |
| `Deadline` | `Engine.Sweep`, once the deadline has passed | expiry, reminders, scheduled steps |
| `LeaseExpiry` | `Engine.Sweep`, once the lease has expired | retry, or move to a reconcile state |

An event with `Claim: true` acquires a lease, and its `To` state is a
**leased state**. An event with `Leased: true` must carry the current lease.
`Register` rejects a spec that breaks these rules:

- Every state named anywhere is listed, and no state is listed twice.
- Event names are unique, and `cancel` is reserved when `Canceled` is set.
- No event leaves a final state. The initial state is neither final nor
  leased. Reconcile states are not final, and the canceled state is final.
- Only claim events enter leased states, and claim events do not enter
  final states.
- `Leased` and `LeaseExpiry` events start from leased states. Claim
  events never start from a reconcile state.
- A state has at most one Deadline event. `MaxAttempts` applies only to
  LeaseExpiry events, and the last LeaseExpiry event of a state has none.
- A state in `Timeouts` has a Deadline event, and its duration is positive.

`Spec.OnEnter` runs inside the transaction after every transition and after
`Start`. It receives the process in its new state. It can write your own
rows through the context and return messages to stage. If it returns an
error, the transition rolls back. Keep it fast and free of external
effects, because a retried transaction runs it again.

## Guarantees

1. **One transition per race.** Each change runs in a transaction that
   locks the process row: `SELECT ... FOR UPDATE` on PostgreSQL. The change
   checks the state, and then writes with `WHERE version = ?`. Concurrent
   transitions of one process run one after another. The later ones see the
   new state and are refused with a typed error.
2. **Idempotent requests.** `Start` with a key that already exists returns
   that process and `ErrDuplicate`. An event that the state no longer allows
   returns `ErrDuplicate` if it was the last event applied. A claim by the
   owner that already holds the lease does the same, with that lease.
   Nothing changes, so you can treat these as success.
3. **Final means final.** An event for a finished process returns
   `ErrFinished` and the outcome that won. A late reply never reopens a
   canceled process, and a late decision never revives an expired one.
4. **Stale executors lose.** Each claim increments the lease generation.
   Heartbeats, reports and Leased events must carry the current owner and
   generation, or they get `ErrStaleLease`. This holds after the process has
   ended, too.
5. **No silent re-execution.** A process in a reconcile state cannot be
   claimed. Only a signal moves it on.
6. **Atomic side effects.** Messages in `Change.Messages`, `Start.Messages`
   and those from `OnEnter` are staged in the transition's transaction. They
   are published if and only if the transition commits.
7. **Restart safety.** State, deadlines and leases live in the row. A new
   engine on the same database continues every waiting process, and its
   sweeper fires what came due while nothing was running.

tide uses the engine's clock (`Config.Now`) for every deadline, lease and
timestamp. Replicas' clocks must agree to well within your lease TTLs.

## Wait for a decision

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/tide/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/tide/demo.webp" alt="A deployment can be approved while pending or expire at the 24-hour deadline. Once a transition wins, later decisions cannot change the outcome." width="760"></a></p>

Start a process in a waiting state with a deadline, either from
`Spec.Timeouts` or from `Start.Deadline`. Then fire the decision as a signal
event, and declare the timeout as a Deadline event from the same state.
Whichever commits first wins. The other gets `ErrFinished`, along with the
process, so the UI can say "this request expired" or "Bob already
approved".

For a vote or a multi-step approval, keep the tally in `T`. Fire a
self-transition, such as `vote` from `voting` to `voting`, with an `Update`
that records the vote. Once the quorum is reached, fire `pass`. Each vote
is a compare-and-set on the version, so concurrent votes are never lost.
`Change.Version` makes a transition conditional on the version a UI
displayed. A mismatch returns `ErrConflict`.

## Wait for an execution

Declare a ready state, a claim event into a leased state, and Leased result
events:

```go
Events: []tide.Event{
	{Name: "start", From: []tide.State{"queued"}, To: "running", Claim: true},
	{Name: "succeed", From: []tide.State{"running"}, To: "succeeded", Leased: true},
	{Name: "fail", From: []tide.State{"running"}, To: "failed", Leased: true},
	// When the lease expires: retry twice, then admit the outcome is unknown.
	{Name: "retry", From: []tide.State{"running"}, To: "queued", On: tide.LeaseExpiry, MaxAttempts: 3},
	{Name: "lost", From: []tide.State{"running"}, To: "unknown", On: tide.LeaseExpiry},
	// The application resolves unknown outcomes.
	{Name: "confirm", From: []tide.State{"unknown"}, To: "succeeded"},
	{Name: "deny", From: []tide.State{"unknown"}, To: "failed"},
	{Name: "escalate", From: []tide.State{"unknown"}, To: "manual_review"},
},
Reconcile: []tide.State{"unknown"},
```

An executor works like this:

```go
p, err := runs.ClaimNext(ctx, "start", workerID, 30*time.Second) // or Claim(ctx, id, ...)
if errors.Is(err, tide.ErrNoWork) {
	return nil
}
// Record the external request before making it.
_, err = runs.Report(ctx, p.ID, p.Lease, tide.Report{ExternalID: requestID, Checkpoint: "submitted"})
// ... call the remote system, renewing the lease while it runs:
p, err = runs.Heartbeat(ctx, p.ID, p.Lease, 30*time.Second)
// ... and report the outcome under the lease.
_, err = runs.Fire(ctx, p.ID, "succeed", tide.Change[Run]{Lease: p.Lease, Result: out})
if errors.Is(err, tide.ErrStaleLease) {
	// Another attempt has taken over, or the process was canceled: discard out.
}
```

- `ClaimNext` takes the oldest process that the claim event applies to and
  that no live lease holds. On PostgreSQL it uses `SKIP LOCKED`, so
  replicas get different processes.
- Each claim sets the lease to `now + ttl`, increments
  `Lease.Generation`, and increments `Attempts`.
- A lease that expired can still be renewed until another claim or the
  sweeper acts on it. To let workers take over an expired lease directly,
  add the leased state to the claim event's `From`.
- When the sweeper finds an expired lease, it fires the first LeaseExpiry
  event of the state whose `MaxAttempts` is zero or above `Attempts`.
  Leaving a leased state clears the lease owner and expiry. The generation
  stays, so stale results are still detected.
- Retry only idempotent steps. For a step whose side effect cannot be
  repeated, make the LeaseExpiry event enter a reconcile state. The process
  keeps `ExternalID`, `Checkpoint` and `Progress` there. Your reconciler
  lists the reconcile state, asks the external system, and fires `confirm`,
  `deny` or `escalate`.
- `Cancel` stops a running process without the lease. The executor's next
  heartbeat or result gets `ErrStaleLease` or `ErrFinished`.

## Wait for a time

A Deadline event is a timer stored in the row. A reminder is a process
whose initial state has a deadline and a Deadline event. The hook or a
consumer of the staged message sends it:

```go
tide.Spec[Reminder]{
	Kind:    "reminder",
	States:  []tide.State{"scheduled", "sent", "canceled"},
	Initial: "scheduled",
	Final:   []tide.State{"sent", "canceled"},
	Canceled: "canceled",
	Events: []tide.Event{
		{Name: "snooze", From: []tide.State{"scheduled"}, To: "scheduled"},
		{Name: "fire", From: []tide.State{"scheduled"}, To: "sent", On: tide.Deadline},
	},
	OnEnter: func(ctx context.Context, p tide.Process[Reminder]) ([]dove.Message, error) {
		if p.State != "sent" {
			return nil, nil
		}
		return []dove.Message{{Topic: "reminders.due", Key: p.ID, Payload: p.Data.Body}}, nil
	},
}

reminders.Start(ctx, tide.Start[Reminder]{Key: key, Deadline: at, Data: r})
reminders.Fire(ctx, id, "snooze", tide.Change[Reminder]{Deadline: at.Add(time.Hour)})
```

Every transition sets the deadline of the state it enters. It uses
`Change.Deadline` if given, then `Spec.Timeouts`, and otherwise leaves no
deadline. A deadline on a state without a Deadline event is rejected with
`ErrInvalid`. A follow-up chain is a sequence of waiting states, each with
its own Deadline event to the next one, and an `answered` signal that ends
it from any of them.

## Transactions and the outbox

`NewSQLStore` takes a `*cask.DB`. Every call joins the transaction that the
context carries, which commits or rolls back with your own writes:

```go
err := db.Tx(ctx, func(ctx context.Context) error {
	if err := orders.Insert(ctx, &order); err != nil {
		return err
	}
	_, err := approvals.Start(ctx, tide.Start[Approval]{Key: order.ID, Data: a})
	return err
})
```

With a plain `*sql.Tx`, pass `tide.WithTx(ctx, tx)` instead. Without either,
each call runs in a cask transaction of its own.

Set `SQLConfig.Outbox` to a dove/outbox `*outbox.Outbox`. Messages then go
into the outbox table in the transition's transaction, and tide wakes the
relay after the commit. If the program crashes after the commit, the relay
delivers the message when it next runs. If it crashes after publishing but
before marking the message sent, the relay may deliver it again with the
same ID. Make the consumer idempotent: a duplicate `Claim` returns
`ErrDuplicate` or `ErrLeased`, and a duplicate `Fire` returns `ErrDuplicate`.

Observers and the outbox wake run after the commit of a cask transaction.
With `WithTx`, tide cannot see the commit, so they run when the call
returns. The relay still picks the message up at its next poll.

## Sweeping

`Engine.Sweep(ctx)` finds processes whose deadline or lease expiry is due,
in states that have a matching event, for every registered kind. It fires
each one in its own transaction, which first checks that the event is still
due. It returns how many it fired. Run it periodically:

```go
sched := tick.Scheduler{Claimer: box.Claimer()} // optional: one replica per run
sched.Add(engine.SweepJob(5 * time.Second))
app.Add(srv.Serve("jobs", &sched))
```

`SweepJob` returns a `tick.Job` named `tide-sweep`. It skips a run while the
previous one is busy, with the interval as its timeout. Sweeping on every
replica is safe: a process that two sweepers find changes once. The claimer
just saves the duplicate work. A deadline fires up to one interval late.
Register every kind on the engine that sweeps. Processes of kinds it does
not know are left alone, so several services can share a table.

## Listing

```go
page, err := approvals.List(ctx, tide.Query{
	Subject: userID,
	States:  []tide.State{"pending"},
	Limit:   20,
	After:   req.Cursor, // page.Next of the previous page
})
```

Results are ordered by ID, which is creation order for generated IDs. The
cursor is opaque. `Get` and `ByKey` read one process. Reads join the
transaction in the context, so a hook sees its own transaction's writes.

## Errors

Every error matches one of these with `errors.Is` and carries an
`errs.Code`. A refused call also returns the current process.

| Error | Code | Meaning |
| --- | --- | --- |
| `ErrNotFound` | `TIDE_NOT_FOUND` | No process with that ID or key in this kind |
| `ErrDuplicate` | `TIDE_DUPLICATE` | The same request already took effect; treat as success |
| `ErrFinished` | `TIDE_FINISHED` | Another event ended the process first |
| `ErrTransition` | `TIDE_TRANSITION` | The current state does not allow the event |
| `ErrConflict` | `TIDE_CONFLICT` | `Change.Version` is not current |
| `ErrStaleLease` | `TIDE_STALE_LEASE` | The lease is not the current one |
| `ErrLeased` | `TIDE_LEASED` | Another owner holds a live lease |
| `ErrNoWork` | `TIDE_NO_WORK` | `ClaimNext` found nothing to claim |
| `ErrInvalid` | `TIDE_INVALID` | Bad spec, argument, deadline or stored data |

Errors from `Change.Update` and `OnEnter` are returned as they are, and the
transition rolls back.

## Storage

`store.Schema()` returns `CREATE ... IF NOT EXISTS` statements for the table,
`tide_process` by default, and its indexes:

- a unique index on `(kind, idempotency_key)`;
- indexes on `(kind, state, id)` and `(kind, subject, id)`, for listing and
  claiming;
- partial indexes on `deadline` and `lease_expires` of unfinished
  processes, for the sweeper.

`SQLConfig.Table` sets another name, optionally schema-qualified. The
indexes are named after it.

- **PostgreSQL** is the primary target. Data, progress and results are
  `JSONB`, and times are `TIMESTAMPTZ`, stored to the microsecond.
  Transitions lock rows with `FOR UPDATE`, and `ClaimNext` skips locked
  rows. Use the default READ COMMITTED isolation.
- **SQLite** stores JSON as text and times as microseconds since the Unix
  epoch. SQLite serializes writers, so open it with one connection. It
  suits tests and single-node programs.
- **MySQL** is not supported yet.

`NewMemoryStore` keeps processes in memory and runs transactions one at a
time. Read the messages it stages with `Messages`. It suits tests.

Finished processes stay in the table. Delete old ones yourself, for example
`DELETE FROM tide_process WHERE ended_at < now() - interval '90 days'`.

## Observability

`Config.Observe` is called after each committed transition with a
`Transition`. That includes the kind, ID, event, from and to states, the
trigger, the new version and whether the process finished. It is called for
`Start` too, with an empty event and an empty from state. Use it for
metrics, traces or an audit log. A panic in it is recovered and logged.
`Config.Logger` gets each transition at debug level, sweep failures and
observer panics. tide does not import OpenTelemetry.

## API at a glance

| Task | API |
| --- | --- |
| Define a kind | `Spec`, `Event`, `State`, `Trigger` (`Signal`, `Deadline`, `LeaseExpiry`) |
| Set up | `New`, `Config`, `Register`, `MustRegister` |
| Store | `NewSQLStore`, `SQLConfig`, `SQLStore.Schema`, `Outbox`, `NewMemoryStore` |
| Start and query | `Kind.Start`, `Kind.Get`, `Kind.ByKey`, `Kind.List`, `Query`, `Page` |
| Signal | `Kind.Fire`, `Kind.Cancel`, `Change` |
| Execute | `Kind.Claim`, `Kind.ClaimNext`, `Kind.Heartbeat`, `Kind.Report`, `Lease`, `Report` |
| Time | `Engine.Sweep`, `Engine.SweepJob` |
| Transactions | `WithTx`, or a cask transaction in the context |
| Test a store | `tidetest.Run` |

## Development

`make check` checks formatting and module metadata. It vets both modules,
checks `go fix`, and runs shuffled race tests. It also enforces 95%
statement coverage of the root package. The `integration` module holds the
SQLite and PostgreSQL drivers, which the library itself does not import. It
runs the `tidetest` suite and the transaction tests on SQLite. Its coverage
counts toward the root package.

`make integration` starts a disposable PostgreSQL 18.7 container. It runs
the same suite there, plus these tests:

- crash points around a real dove/outbox relay;
- two engines racing a sweeper against decisions;
- a schema-qualified table.

## Versioning

tide follows [semantic versioning](https://semver.org/). Minor releases
before v1.0 may change the API. Changes are listed in the
[changelog](CHANGELOG.md).

tide is released under the [MIT License](LICENSE).
