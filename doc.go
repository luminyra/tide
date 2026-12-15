// Package tide runs durable processes that wait: for a human decision, for
// an execution on a remote worker, or for a time. Each process is one row
// in the application's database with a state, typed data, a deadline and an
// execution lease, and every change to it is a compare-and-set transition,
// so a decision and a timeout, or two executors, can race without both
// winning.
//
// A [Spec] lists a kind's states and the [Event]s allowed between them;
// [Register] validates it and returns a [Kind] whose methods start
// processes, fire signals, claim leases and query. [Kind.ClaimNextWith]
// claims the next process that a [Filter] admits, by subject and labels in
// the database and by an optional bounded Go predicate. [Engine.Sweep] fires
// due Deadline and LeaseExpiry events; schedule it with [Engine.SweepJob].
// Transitions stage messages in a github.com/luminyra/dove/outbox in the
// same transaction, and join the application's cask transaction or the
// *sql.Tx set with [WithTx].
//
// [NewSQLStore] keeps processes in PostgreSQL or SQLite, and
// [NewMemoryStore] in memory, for tests.
//
// tide is not a workflow engine: there is no replay of workflow code, no
// DAG and no history of events. A process is a state machine whose state
// is stored, and the application drives it.
package tide
