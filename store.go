package tide

import (
	"context"
	"time"

	"github.com/luminyra/dove"
)

// Store keeps processes. [NewSQLStore] keeps them in PostgreSQL or SQLite,
// [NewMemoryStore] in memory, for tests and single-process programs.
type Store interface {
	// tx runs fn in a transaction, joining one that ctx carries.
	tx(ctx context.Context, fn func(ctx context.Context, w writer) error) error
	get(ctx context.Context, kind, id string) (record, error)
	byKey(ctx context.Context, kind, key string) (record, error)
	// list returns up to limit records of kind with IDs after the cursor ID,
	// in ID order.
	list(ctx context.Context, kind string, q Query, after string, limit int) ([]record, error)
	// due returns up to limit processes whose deadline or lease expiry has
	// passed at now, in the states of targets.
	due(ctx context.Context, now time.Time, targets []target, after string, limit int) ([]ref, error)
}

// writer changes processes inside a transaction.
type writer interface {
	// lock reads a process and locks it until the transaction ends.
	lock(ctx context.Context, kind, id string) (record, error)
	// insert writes r unless a process of its kind has its key, in which
	// case it returns that process and false.
	insert(ctx context.Context, r record) (record, bool, error)
	// update writes r if the stored version is still prev.
	update(ctx context.Context, r record, prev int64) error
	// next locks the oldest process of kind in one of states that no live
	// lease holds and that sel admits, skipping processes locked by other
	// transactions. With sel.match, it examines at most sel.scan
	// candidates.
	next(ctx context.Context, kind string, states []State, now time.Time, sel selector) (record, error)
	// stage stages messages for publication when the transaction commits.
	stage(ctx context.Context, msgs []dove.Message) error
	// afterCommit runs fn once the transaction commits.
	afterCommit(ctx context.Context, fn func(context.Context))
}

// target names the states of a kind whose deadlines and lease expiries the
// sweeper handles.
type target struct {
	kind     string
	deadline []State
	expiry   []State
}

type ref struct{ kind, id string }
