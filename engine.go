package tide

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
)

// Config configures an [Engine]. The zero value is ready to use.
type Config struct {
	// Logger receives sweep failures and observer panics, and transitions at
	// debug level. Nil uses slog.Default().
	Logger *slog.Logger
	// Now returns the current time. Nil uses time.Now. Times are stored to
	// the microsecond.
	Now func() time.Time
	// Observe, when set, is called after each transition commits, for
	// metrics, traces or audit logs. It must be quick; a panic is recovered
	// and logged.
	Observe func(ctx context.Context, t Transition)
	// SweepBatch is how many due processes Sweep reads at a time. Zero
	// means 100.
	SweepBatch int
}

// Transition describes one committed transition, for Config.Observe.
type Transition struct {
	Kind, ID, Key string
	Event         string
	From, To      State
	Trigger       Trigger
	// Version is the process's version after the transition.
	Version int64
	// Finished reports whether To is a final state.
	Finished bool
	Time     time.Time
}

// Engine runs the processes of the kinds registered with it on one [Store].
// It is safe for concurrent use. Engines in several processes or replicas
// can share a database: the store serializes transitions per process.
type Engine struct {
	store   Store
	logger  *slog.Logger
	clock   func() time.Time
	observe func(context.Context, Transition)
	batch   int

	mu    sync.RWMutex
	kinds map[string]kindHandle
}

// kindHandle is the untyped side of a Kind, used by Sweep.
type kindHandle interface {
	compiled() *spec
	sweepOne(ctx context.Context, id string) (bool, error)
}

// New returns an engine keeping processes in store.
func New(store Store, cfg Config) (*Engine, error) {
	if store == nil {
		return nil, invalid("nil store")
	}
	if cfg.SweepBatch < 0 {
		return nil, invalid("negative SweepBatch")
	}
	e := &Engine{
		store:   store,
		logger:  cfg.Logger,
		clock:   cfg.Now,
		observe: cfg.Observe,
		batch:   cfg.SweepBatch,
		kinds:   map[string]kindHandle{},
	}
	if e.logger == nil {
		e.logger = slog.Default()
	}
	if e.clock == nil {
		e.clock = time.Now
	}
	if e.batch == 0 {
		e.batch = 100
	}
	return e, nil
}

func (e *Engine) now() time.Time { return e.clock().UTC().Truncate(time.Microsecond) }

// Kind is a registered kind of process with data of type T. Its methods
// run each change in a transaction: the one ctx carries, see [WithTx], or
// one of their own.
type Kind[T any] struct {
	e           *Engine
	s           *spec
	onEntry     func(context.Context, Entry[T]) ([]dove.Message, error)
	deadlineFor func(Entry[T]) time.Time
}

// Register validates spec and adds its kind to e. Register each kind once,
// during assembly, on every engine that runs it, including the one that
// sweeps it.
func Register[T any](e *Engine, spec Spec[T]) (*Kind[T], error) {
	c, err := compile(spec)
	if err != nil {
		return nil, err
	}
	k := &Kind[T]{e: e, s: c, onEntry: spec.OnEntry, deadlineFor: spec.DeadlineFor}
	if f := spec.OnEnter; f != nil {
		k.onEntry = func(ctx context.Context, e Entry[T]) ([]dove.Message, error) { return f(ctx, e.Process) }
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.kinds[c.kind] != nil {
		return nil, invalid("kind %q registered twice", c.kind)
	}
	e.kinds[c.kind] = k
	return k, nil
}

// MustRegister is Register that panics on an error.
func MustRegister[T any](e *Engine, spec Spec[T]) *Kind[T] {
	k, err := Register(e, spec)
	if err != nil {
		panic(err)
	}
	return k
}

// Name returns the kind's name.
func (k *Kind[T]) Name() string { return k.s.kind }

func (k *Kind[T]) compiled() *spec { return k.s }

// Get returns the process with the ID, or ErrNotFound.
func (k *Kind[T]) Get(ctx context.Context, id string) (Process[T], error) {
	r, err := k.e.store.get(ctx, k.s.kind, id)
	if err != nil {
		return Process[T]{}, err
	}
	return decode[T](r)
}

// ByKey returns the process with the idempotency key, or ErrNotFound.
func (k *Kind[T]) ByKey(ctx context.Context, key string) (Process[T], error) {
	r, err := k.e.store.byKey(ctx, k.s.kind, key)
	if err != nil {
		return Process[T]{}, err
	}
	return decode[T](r)
}

// List returns a page of the kind's processes matching q, oldest first.
func (k *Kind[T]) List(ctx context.Context, q Query) (Page[T], error) {
	limit := q.Limit
	switch {
	case limit < 0 || limit > 1000:
		return Page[T]{}, invalid("limit %d outside 0 to 1000", limit)
	case limit == 0:
		limit = 50
	}
	var after string
	if q.After != "" {
		var err error
		if after, err = decodeCursor(q.After); err != nil {
			return Page[T]{}, err
		}
	}
	rows, err := k.e.store.list(ctx, k.s.kind, q, after, limit+1)
	if err != nil {
		return Page[T]{}, err
	}
	var page Page[T]
	if len(rows) > limit {
		rows = rows[:limit]
		page.Next = encodeCursor(rows[limit-1].ID)
	}
	page.Items = make([]Process[T], 0, len(rows))
	for _, r := range rows {
		p, err := decode[T](r)
		if err != nil {
			return Page[T]{}, err
		}
		page.Items = append(page.Items, p)
	}
	return page, nil
}

// Start creates a process in the initial state. With a key that a process
// of the kind already has, it returns that process and ErrDuplicate, and
// changes nothing.
func (k *Kind[T]) Start(ctx context.Context, in Start[T]) (Process[T], error) {
	data, err := encodeJSON(in.Data)
	if err != nil {
		return Process[T]{}, err
	}
	tags, err := labels(in.Labels)
	if err != nil {
		return Process[T]{}, err
	}
	var out record
	var refused error
	err = k.e.store.tx(ctx, func(ctx context.Context, w writer) error {
		refused = nil
		now := k.e.now()
		r := record{
			ID: in.ID, Kind: k.s.kind, Key: in.Key, Subject: in.Subject, Labels: tags, State: k.s.initial,
			Version: 1, Data: data, Created: now, Updated: now,
		}
		if r.ID == "" {
			r.ID = newID(now)
		}
		if r.Key == "" {
			r.Key = r.ID
		}
		if err := k.setDeadline(&r, record{}, Signal, in.Deadline, now); err != nil {
			return err
		}
		stored, created, err := w.insert(ctx, r)
		if err != nil {
			return err
		}
		out = stored
		if !created {
			refused = k.refusal(ErrDuplicate, stored, "start")
			return nil
		}
		return k.entered(ctx, w, stored, record{}, "", Signal, in.Messages)
	})
	return k.result(out, refused, err)
}

// Fire applies a Signal event. It refuses, returning the current process
// and the error:
//   - ErrDuplicate when the event is not allowed now but was the last one
//     applied, as when two approvers press the button at once;
//   - ErrFinished when another event ended the process;
//   - ErrTransition when the state does not allow the event;
//   - ErrStaleLease when a Leased event carries a lease other than the
//     current one;
//   - ErrConflict when Change.Version is set and is not the current version.
func (k *Kind[T]) Fire(ctx context.Context, id, event string, c Change[T]) (Process[T], error) {
	e := k.s.events[event]
	if e == nil || e.On != Signal || e.Claim {
		return Process[T]{}, invalid("kind %q has no signal event %q", k.s.kind, event)
	}
	return k.write(ctx, event, lockID(k.s.kind, id), &c, func(cur, next *record, now time.Time) (*step, error) {
		if e.Leased && c.Lease.Generation != cur.LeaseGeneration {
			return nil, ErrStaleLease
		}
		if !e.allows(cur.State) {
			return nil, k.notAllowed(cur, event)
		}
		if e.Leased && (cur.LeaseOwner == "" || c.Lease.Owner != cur.LeaseOwner) {
			return nil, ErrStaleLease
		}
		if c.Version != 0 && c.Version != cur.Version {
			return nil, ErrConflict
		}
		return &step{event: event, to: e.To, trigger: Signal}, nil
	})
}

// Cancel moves the process from any state that is not final to
// Spec.Canceled. A canceled process is finished: later results and signals
// get ErrFinished and never reopen it. Cancel takes no lease, so it also
// stops a process an executor is running; the executor's next heartbeat
// gets ErrStaleLease.
func (k *Kind[T]) Cancel(ctx context.Context, id string, c Change[T]) (Process[T], error) {
	if k.s.canceled == "" {
		return Process[T]{}, invalid("kind %q has no canceled state", k.s.kind)
	}
	return k.write(ctx, CancelEvent, lockID(k.s.kind, id), &c, func(cur, next *record, now time.Time) (*step, error) {
		if !cur.Ended.IsZero() {
			return nil, k.notAllowed(cur, CancelEvent)
		}
		if c.Version != 0 && c.Version != cur.Version {
			return nil, ErrConflict
		}
		return &step{event: CancelEvent, to: k.s.canceled, trigger: Signal}, nil
	})
}

// Heartbeat extends the lease to ttl from now. It returns ErrStaleLease
// when the lease is no longer the current one. A lease that expired but was
// not yet taken over or acted on by the sweeper can still be renewed.
func (k *Kind[T]) Heartbeat(ctx context.Context, id string, lease Lease, ttl time.Duration) (Process[T], error) {
	if ttl <= 0 {
		return Process[T]{}, invalid("lease ttl %v is not positive", ttl)
	}
	return k.write(ctx, "heartbeat", lockID(k.s.kind, id), nil, func(cur, next *record, now time.Time) (*step, error) {
		if !current(cur, lease) {
			return nil, ErrStaleLease
		}
		next.LeaseExpires = now.Add(ttl)
		return nil, nil
	})
}

// Report records progress, the external request ID or a checkpoint without
// changing the state. On a process an executor holds, lease must be the
// current lease, or Report returns ErrStaleLease; on any other process it
// must be the zero Lease. A finished process returns ErrFinished.
//
// Record the external request ID before making a request whose outcome may
// be lost, so that a lease that expires mid-request leaves the ID for
// reconciliation.
func (k *Kind[T]) Report(ctx context.Context, id string, lease Lease, r Report) (Process[T], error) {
	c := Change[T]{Progress: r.Progress, ExternalID: r.ExternalID, Checkpoint: r.Checkpoint}
	return k.write(ctx, "report", lockID(k.s.kind, id), &c, func(cur, next *record, now time.Time) (*step, error) {
		if !cur.Ended.IsZero() {
			return nil, ErrFinished
		}
		if (cur.LeaseOwner != "" || lease != Lease{}) && !current(cur, lease) {
			return nil, ErrStaleLease
		}
		return nil, nil
	})
}

func current(cur *record, l Lease) bool {
	return cur.LeaseOwner != "" && l.Owner == cur.LeaseOwner && l.Generation == cur.LeaseGeneration
}

// sweepOne fires the Deadline or LeaseExpiry event that is due for the
// process, if any.
func (k *Kind[T]) sweepOne(ctx context.Context, id string) (bool, error) {
	_, err := k.write(ctx, "sweep", lockID(k.s.kind, id), nil, func(cur, next *record, now time.Time) (*step, error) {
		if !cur.Ended.IsZero() {
			return nil, errNotDue
		}
		if e := k.s.deadline[cur.State]; e != nil && !cur.Deadline.IsZero() && !now.Before(cur.Deadline) {
			return &step{event: e.Name, to: e.To, trigger: Deadline}, nil
		}
		if cur.LeaseOwner != "" && !now.Before(cur.LeaseExpires) {
			for _, e := range k.s.expiry[cur.State] {
				if e.MaxAttempts == 0 || cur.Attempts < e.MaxAttempts {
					return &step{event: e.Name, to: e.To, trigger: LeaseExpiry}, nil
				}
			}
		}
		return nil, errNotDue
	})
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, errNotDue), errors.Is(err, ErrNotFound):
		return false, nil
	}
	return false, err
}

var errNotDue = errs.Sentinel("tide: not due")

// step is a state transition decided by an edit. A step with no To state
// writes next without a transition and without the change, and returns
// refuse, as a duplicate claim that renews its lease does.
type step struct {
	event   string
	to      State
	trigger Trigger
	refuse  error
}

// edit decides a change from the current record. It may modify next, and
// returns the transition to apply, if any, or a refusal: an error matching
// one of the sentinels that leaves the process unchanged.
type edit func(cur, next *record, now time.Time) (*step, error)

type loader func(ctx context.Context, w writer, now time.Time) (record, error)

func lockID(kind, id string) loader {
	return func(ctx context.Context, w writer, _ time.Time) (record, error) {
		return w.lock(ctx, kind, id)
	}
}

// write loads a process in a transaction, lets fn decide, applies c and
// the transition, and stages the messages.
func (k *Kind[T]) write(ctx context.Context, name string, load loader, c *Change[T], fn edit) (Process[T], error) {
	var out record
	var refused error
	err := k.e.store.tx(ctx, func(ctx context.Context, w writer) error {
		refused = nil
		now := k.e.now()
		cur, err := load(ctx, w, now)
		if err != nil {
			return err
		}
		out = cur
		next := cur
		st, err := fn(&cur, &next, now)
		if err != nil {
			refused = k.refusal(err, cur, name)
			return nil
		}
		bare := st != nil && st.to == ""
		if bare {
			refused = k.refusal(st.refuse, cur, name)
			st = nil
		}
		var msgs []dove.Message
		if c != nil && !bare {
			if err := k.apply(&next, c); err != nil {
				return err
			}
			msgs = c.Messages
		}
		next.Version = cur.Version + 1
		next.Updated = now
		if st != nil {
			var deadline time.Time
			var reason string
			if c != nil {
				deadline, reason = c.Deadline, c.Reason
			}
			if err := k.enter(&next, cur, st, deadline, reason, now); err != nil {
				return err
			}
		}
		if err := w.update(ctx, next, cur.Version); err != nil {
			return err
		}
		out = next
		if st == nil {
			return w.stage(ctx, msgs)
		}
		return k.entered(ctx, w, next, cur, st.event, st.trigger, msgs)
	})
	return k.result(out, refused, err)
}

// apply writes the non-state fields of a change.
func (k *Kind[T]) apply(next *record, c *Change[T]) error {
	if c.Update != nil {
		p, err := decode[T](*next)
		if err != nil {
			return err
		}
		if err := c.Update(&p.Data); err != nil {
			return err
		}
		if next.Data, err = encodeJSON(p.Data); err != nil {
			return err
		}
	}
	var err error
	if c.Result != nil {
		if next.Result, err = encodeJSON(c.Result); err != nil {
			return err
		}
	}
	if c.Progress != nil {
		if next.Progress, err = encodeJSON(c.Progress); err != nil {
			return err
		}
	}
	if c.Labels != nil {
		if next.Labels, err = labels(c.Labels); err != nil {
			return err
		}
	}
	if c.ExternalID != "" {
		next.ExternalID = c.ExternalID
	}
	if c.Checkpoint != "" {
		next.Checkpoint = c.Checkpoint
	}
	return nil
}

// enter moves next, which was cur, into the step's state.
func (k *Kind[T]) enter(next *record, cur record, st *step, deadline time.Time, reason string, now time.Time) error {
	next.State = st.to
	next.Event = st.event
	if !k.s.leased[st.to] {
		next.LeaseOwner = ""
		next.LeaseExpires = time.Time{}
	}
	if k.s.final[st.to] {
		if !deadline.IsZero() {
			return invalid("deadline for final state %q", st.to)
		}
		next.Deadline = time.Time{}
		next.Ended = now
		next.Reason = cmp.Or(reason, st.event)
		return nil
	}
	return k.setDeadline(next, cur, st.trigger, deadline, now)
}

// setDeadline sets the deadline of r, which entered its state from prev,
// from the explicit deadline, Spec.DeadlineFor or Spec.Timeouts.
func (k *Kind[T]) setDeadline(r *record, prev record, trigger Trigger, deadline time.Time, now time.Time) error {
	if !deadline.IsZero() {
		if k.s.deadline[r.State] == nil {
			return invalid("deadline for state %q, which has no deadline event", r.State)
		}
		r.Deadline = deadline.UTC().Truncate(time.Microsecond)
		return nil
	}
	r.Deadline = time.Time{}
	if k.s.deadline[r.State] == nil {
		return nil
	}
	if k.deadlineFor != nil {
		e, err := entry[T](*r, prev, trigger)
		if err != nil {
			return err
		}
		if d := k.deadlineFor(e); !d.IsZero() {
			r.Deadline = d.UTC().Truncate(time.Microsecond)
			return nil
		}
	}
	if d := k.s.timeouts[r.State]; d > 0 {
		r.Deadline = now.Add(d)
	}
	return nil
}

func entry[T any](r, prev record, trigger Trigger) (Entry[T], error) {
	p, err := decode[T](r)
	return Entry[T]{Process: p, From: prev.State, PrevLease: prev.lease(), Trigger: trigger}, err
}

// entered runs the OnEntry hook for r, which entered its state from prev,
// stages the messages and schedules the observer.
func (k *Kind[T]) entered(ctx context.Context, w writer, r, prev record, event string, trigger Trigger, msgs []dove.Message) error {
	if k.onEntry != nil {
		e, err := entry[T](r, prev, trigger)
		if err != nil {
			return err
		}
		more, err := k.onEntry(ctx, e)
		if err != nil {
			return err
		}
		msgs = append(slices.Clip(msgs), more...)
	}
	if err := w.stage(ctx, msgs); err != nil {
		return err
	}
	t := Transition{
		Kind: r.Kind, ID: r.ID, Key: r.Key, Event: event, From: prev.State, To: r.State,
		Trigger: trigger, Version: r.Version, Finished: !r.Ended.IsZero(), Time: r.Updated,
	}
	w.afterCommit(ctx, func(ctx context.Context) { k.e.notify(ctx, t) })
	return nil
}

func (e *Engine) notify(ctx context.Context, t Transition) {
	if e.logger.Enabled(ctx, slog.LevelDebug) {
		e.logger.DebugContext(ctx, "tide: transition", slog.String("kind", t.Kind), slog.String("id", t.ID),
			slog.String("event", t.Event), slog.String("from", string(t.From)), slog.String("to", string(t.To)),
			slog.String("trigger", t.Trigger.String()))
	}
	if e.observe == nil {
		return
	}
	if err := errs.Recover(func() { e.observe(ctx, t) }); err != nil {
		e.logger.ErrorContext(ctx, "tide: observer panicked", slog.Any("error", err))
	}
}

// notAllowed classifies an event that the current state does not allow.
func (k *Kind[T]) notAllowed(cur *record, event string) error {
	switch {
	case cur.Event == event:
		return ErrDuplicate
	case !cur.Ended.IsZero():
		return ErrFinished
	}
	return ErrTransition
}

func (k *Kind[T]) refusal(sentinel error, r record, event string) error {
	if errors.Is(sentinel, errNotDue) {
		return sentinel
	}
	return errs.Errorf("%w: %s of %s %s in state %s", sentinel, event, r.Kind, r.ID, r.State)
}

func (k *Kind[T]) result(r record, refused, err error) (Process[T], error) {
	if err != nil {
		return Process[T]{}, err
	}
	p, err := decode[T](r)
	if err != nil {
		return p, err
	}
	return p, refused
}
