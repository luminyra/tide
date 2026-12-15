# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
