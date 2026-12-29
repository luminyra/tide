package tide

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
)

// MemoryStore keeps processes in memory, for tests and for programs whose
// processes need not survive a restart. Its transactions run one at a time.
// Messages staged by transitions are kept in commit order; read them with
// Messages.
type MemoryStore struct {
	mu       sync.Mutex // held by the running transaction
	index    memoryIndex
	rows     map[string]record
	keys     map[[2]string]string
	messages []dove.Message
}

// NewMemoryStore returns an empty store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{index: memoryIndex{}, rows: map[string]record{}, keys: map[[2]string]string{}}
}

// Messages returns the messages staged by committed transitions, in order.
func (m *MemoryStore) Messages() []dove.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.messages)
}

type memoryTxKey struct{ m *MemoryStore }

type memoryTx struct {
	undo     []func()
	index    memoryIndex
	rows     map[string]record
	keys     map[[2]string]string
	messages []dove.Message
	after    []func(context.Context)
}

func (m *MemoryStore) tx(ctx context.Context, fn func(context.Context, writer) error) error {
	if tx, ok := ctx.Value(memoryTxKey{m}).(*memoryTx); ok {
		return fn(ctx, tx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx := &memoryTx{}
	if err := m.run(ctx, tx, fn); err != nil {
		return err
	}
	for _, f := range tx.after {
		f(ctx)
	}
	return nil
}

// run runs fn with the store locked and commits its writes if it succeeds.
func (m *MemoryStore) run(ctx context.Context, tx *memoryTx, fn func(context.Context, writer) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// The lock excludes other readers. Keep only the inverse of each write
	// and unwind in reverse order on errors, panics and Goexit.
	tx.rows, tx.keys, tx.index = m.rows, m.keys, m.index
	defer func() {
		for _, undo := range slices.Backward(tx.undo) {
			undo()
		}
	}()
	if err := fn(context.WithValue(ctx, memoryTxKey{m}, tx), tx); err != nil {
		return err
	}
	m.messages = append(m.messages, tx.messages...)
	tx.undo = nil
	return nil
}

// view runs fn on the transaction in ctx, or on the committed state.
func (m *MemoryStore) view(ctx context.Context, fn func(rows map[string]record, keys map[[2]string]string)) {
	if tx, ok := ctx.Value(memoryTxKey{m}).(*memoryTx); ok {
		fn(tx.rows, tx.keys)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	fn(m.rows, m.keys)
}

func notFound(kind, id string) error {
	return errs.Errorf("%w: %s %s", ErrNotFound, kind, id)
}

func (m *MemoryStore) get(ctx context.Context, kind, id string) (r record, err error) {
	m.view(ctx, func(rows map[string]record, _ map[[2]string]string) {
		var ok bool
		if r, ok = rows[id]; !ok || r.Kind != kind {
			err = notFound(kind, id)
		}
	})
	return clone(r), err
}

func (m *MemoryStore) byKey(ctx context.Context, kind, key string) (r record, err error) {
	m.view(ctx, func(rows map[string]record, keys map[[2]string]string) {
		id, ok := keys[[2]string{kind, key}]
		if !ok {
			err = errs.Errorf("%w: %s with key %s", ErrNotFound, kind, key)
			return
		}
		r = rows[id]
	})
	return clone(r), err
}

func (m *MemoryStore) list(ctx context.Context, kind string, q Query, after string, limit int) (out []record, err error) {
	m.view(ctx, func(rows map[string]record, _ map[[2]string]string) {
		k := indexKey{kind: kind, owner: q.LeaseOwner}
		if len(q.States) == 1 {
			k.state = q.States[0]
			if k.owner == "" && q.Subject != "" && k.state != "" {
				k.subject, k.bySubject = q.Subject, true
			}
		}
		for _, id := range m.index.page(k, after) {
			if len(out) >= limit {
				break
			}
			r := rows[id]
			if (len(q.States) == 0 || slices.Contains(q.States, r.State)) &&
				(q.Subject == "" || r.Subject == q.Subject) &&
				(q.LeaseExpiresBy.IsZero() || !r.LeaseExpires.IsZero() && !r.LeaseExpires.After(q.LeaseExpiresBy)) {
				out = append(out, clone(r))
			}
		}
	})
	return out, nil
}

func (m *MemoryStore) due(ctx context.Context, now time.Time, targets []target, after string, limit int) (out []ref, err error) {
	m.view(ctx, func(rows map[string]record, _ map[[2]string]string) {
		for _, r := range rows {
			if r.ID > after && r.Ended.IsZero() && isDue(r, now, targets) {
				out = append(out, ref{r.Kind, r.ID})
			}
		}
	})
	slices.SortFunc(out, func(a, b ref) int { return cmp.Compare(a.id, b.id) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func isDue(r record, now time.Time, targets []target) bool {
	for _, t := range targets {
		if t.kind != r.Kind {
			continue
		}
		if !r.Deadline.IsZero() && !now.Before(r.Deadline) && slices.Contains(t.deadline, r.State) {
			return true
		}
		if r.LeaseOwner != "" && !now.Before(r.LeaseExpires) && slices.Contains(t.expiry, r.State) {
			return true
		}
	}
	return false
}

func (tx *memoryTx) lock(ctx context.Context, kind, id string) (record, error) {
	r, ok := tx.rows[id]
	if !ok || r.Kind != kind {
		return record{}, notFound(kind, id)
	}
	return clone(r), nil
}

func (tx *memoryTx) insert(ctx context.Context, r record) (record, bool, error) {
	if id, ok := tx.keys[[2]string{r.Kind, r.Key}]; ok {
		return clone(tx.rows[id]), false, nil
	}
	if _, ok := tx.rows[r.ID]; ok {
		return record{}, false, invalid("process ID %s already exists", r.ID)
	}
	id, key := r.ID, [2]string{r.Kind, r.Key}
	tx.undo = append(tx.undo, func() {
		tx.index.change(tx.rows[id], record{})
		delete(tx.rows, id)
		delete(tx.keys, key)
	})
	tx.index.change(record{}, r)
	tx.rows[id] = clone(r)
	tx.keys[key] = id
	return r, true, nil
}

// update needs no version check: transactions run one at a time.
func (tx *memoryTx) update(ctx context.Context, r record, _ int64) error {
	old := tx.rows[r.ID]
	tx.undo = append(tx.undo, func() {
		tx.index.change(tx.rows[old.ID], old)
		tx.rows[old.ID] = old
	})
	tx.index.change(old, r)
	tx.rows[r.ID] = clone(r)
	return nil
}

func (tx *memoryTx) next(ctx context.Context, kind string, states []State, now time.Time, sel selector) (record, error) {
	var scanned int
	var last string
	for id := range tx.index.candidates(kind, states, sel) {
		r := tx.rows[id]
		if !slices.Contains(states, r.State) || r.lease().Held(now) || !sel.admits(r, now) {
			continue
		}
		if sel.match == nil {
			return clone(r), nil
		}
		if scanned == sel.scan {
			return record{}, &ScanError{After: last, err: errs.Errorf("%w: %s", ErrNoWork, kind)}
		}
		scanned++
		last = id
		ok, err := sel.match(r)
		if err != nil {
			return record{}, err
		}
		if ok {
			return clone(r), nil
		}
	}
	return record{}, errs.Errorf("%w: %s", ErrNoWork, kind)
}

func (tx *memoryTx) stage(ctx context.Context, msgs []dove.Message) error {
	tx.messages = append(tx.messages, msgs...)
	return nil
}

func (tx *memoryTx) afterCommit(ctx context.Context, fn func(context.Context)) {
	tx.after = append(tx.after, fn)
}

func clone(r record) record {
	r.Data = bytes.Clone(r.Data)
	r.Progress = bytes.Clone(r.Progress)
	r.Result = bytes.Clone(r.Result)
	r.Labels = slices.Clone(r.Labels)
	return r
}
