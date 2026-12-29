# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0] - 2026-12-29

Released as `v0.6.0`.

### Added

- Filter task leases by expiry with Query.WithLeaseExpiresBy.

### Changed

- Index in-memory task queries and journal transaction changes to avoid full snapshots.

## [0.5.1] - 2026-12-29

Released as `v0.5.1`.

### Dependencies

- [`tide`](https://github.com/luminyra/tide/compare/v0.5.0...v0.5.1) updates its Go module dependencies, including `cask v0.8.1`, `dove v0.6.0`, `tick v0.4.0`.

## [0.5.0] - 2026-12-23

Released as `v0.5.0`.

### Added

- `SQLStore.CreateTables` creates the tables and indexes that do not exist, in the transaction in its context if there is one, for programs that do not add `Schema` to their migrations.

### Changed

- `SQLStore` reads rows with cask's `Get` and `List`, so cask's hooks, such as the tracing of obs/otelcask, see the statements, and `Get`, `ByKey` and `List` outside a transaction follow `cask.DB.OnReplica`.
- Requires cask v0.8.0, for `cask.Time`.
- `ClaimNextWith` with `Filter.Subjects` and `Filter.Match` reads the candidates of each subject on their own and merges them, instead of walking the backlog of every other subject. `Schema` creates one more index, `<table>_open`; on an existing table, run `Schema` again to add it.

### Removed

- **Breaking:** `WithTx`. `SQLStore` joins only the transaction of its `cask.DB`, so observers and the outbox wake always run after the commit. Replace `tide.WithTx(ctx, tx)` with `db.Tx(ctx, func(ctx context.Context) error { ... })` on the `cask.DB` given to `NewSQLStore`.
- **Breaking:** the deprecated `Spec.OnEnter`. Use `Spec.OnEntry`, whose `Entry.Process` is the process `OnEnter` received.

## [0.4.0] - 2026-12-20

Released as `v0.4.0`.

### Added

- `Filter.After` restricts `ClaimNextWith` to processes whose ID sorts after a cursor, and `ScanError`, which `ClaimNextWith` returns when `Match` rejected `Filter.Scan` candidates and more may follow. It matches `ErrNoWork`, as before, and its `After` field is the cursor that continues past the rejected candidates, so callers can stop a run of rejected processes at the head of the queue from starving the ones behind it.

### Fixed

- `Engine.Sweep` walks the due processes with an ID cursor instead of rereading the head of the queue, and no longer stops after a batch in which nothing fired. A batch of processes whose transitions keep failing no longer hides every due deadline and lease expiry behind it.
- `SQLStore`: `Start` with a `Start.ID` that already exists returns `ErrInvalid`, as `MemoryStore` does, instead of a raw primary-key violation that aborted the PostgreSQL transaction.
- Generated IDs use the standard library's `uuid.NewV7`, so IDs made within one millisecond also sort in creation order.
- `tidetest`: the conformance suite checks the errors of its `Claim` calls.

## [0.3.1] - 2026-12-18

Released as `v0.3.1`.

### Changed

- The SQL store uses cask v0.6.0's dialect helpers (`Dialect.Rebind`, `Dialect.TimeArg`, `ScanTime`, `Dialect.Is`) instead of its own copies; stored data is unchanged.

## [0.3.0] - 2026-12-15

Released as `v0.3.0`.

### Removed

- **Breaking:** `SQLStore.Upgrade`, and the upgrade statements in `Schema`. `Schema` creates the current table and indexes; until 1.0 there are no upgrade paths between versions, so recreate tables made by an earlier version.

## [0.2.0] - 2026-12-15

Released as `v0.2.0`.

### Added

- `Kind.ClaimWith` and `Kind.ClaimNextWith` take a `Claim[T]`: a claim that writes a `Change[T]` (data update, deadline, labels, progress, messages) in its transaction, conditional on `Change.Version` or `Change.Lease`.
- `Filter[T]` for `ClaimNextWith`: `Subjects`, `Within` (labels ⊆ set), `Has` (labels ⊇ set) and `SkipOverdue` run inside the `FOR UPDATE SKIP LOCKED` query; `Match` is a Go predicate over at most `Scan` candidates that locks only the one it accepts.
- `Process.Labels`, `Start.Labels` and `Change.Labels`: indexed tags such as required capabilities, sorted and deduplicated.
- Lease continuation: a claim event from a leased state, fired by the owner of the live lease, keeps the lease generation. `Event.NoAttempt` makes a claim a reservation that does not count an attempt, so a delivery can be acknowledged as an execution under one lease.
- `Leased` events may enter leased states, keeping the lease.
- `Kind.Transfer` hands a lease to another owner and increments the generation; `Query.LeaseOwner` lists the processes an owner holds.
- `Spec.DeadlineFor` computes the deadline of a state the transition gives none for, including transitions the sweeper fires, so a re-queued process keeps its own absolute deadline.
- `Spec.OnEntry` receives an `Entry[T]` with the previous state, the previous lease and the trigger.
- `SQLStore.Upgrade` returns the statements that upgrade a v0.1 table; see "Upgrade from v0.1" in the README.

### Changed

- The table has a `labels` column (`JSONB`, or JSON text on SQLite) and new `_owner` and, on PostgreSQL, `_labels` indexes. On PostgreSQL `Schema` now includes the upgrade statements and stays idempotent; on SQLite run `Upgrade` once on a v0.1 table. Apply them before starting the new version.
- A duplicate claim by the owner of the live lease now renews the lease to the claim's TTL (and bumps the version) before returning `ErrDuplicate`.

### Deprecated

- `Spec.OnEnter`: use `Spec.OnEntry`. Setting both is `ErrInvalid`.

## [0.1.0] - 2026-12-15

Released as `v0.1.0`.

### Added

- `Spec[T]` and `Event` define a kind's states and transitions, with `Signal`, `Deadline` and `LeaseExpiry` triggers, final, reconcile, leased and canceled states, per-state timeouts and an `OnEnter` hook; `Register` validates them.
- `Kind.Start` with idempotency keys, `Fire`, `Cancel`, `Get`, `ByKey` and cursor-paginated `List` by state and subject.
- Compare-and-set transitions: concurrent changes of one process apply one at a time, and refusals return the current process with `ErrDuplicate`, `ErrFinished`, `ErrTransition`, `ErrConflict` or `ErrStaleLease`.
- Execution leases: `Claim`, `ClaimNext` (`SKIP LOCKED` on PostgreSQL), `Heartbeat` and `Report`, with lease generations, attempt counts, retry limits and reconcile states for unknown outcomes.
- `Engine.Sweep` and `Engine.SweepJob`, a tick job, fire due deadlines and expired leases.
- `NewSQLStore` for PostgreSQL and SQLite on a cask DB, joining cask transactions or a `*sql.Tx` from `WithTx`, and staging messages in a dove/outbox in the transition's transaction; `NewMemoryStore` for tests.
- `Config.Observe` and debug logging of transitions.
- `tidetest.Run`, the store conformance suite.
