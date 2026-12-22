package tide

import (
	"context"
	"slices"
	"time"
)

// Claim describes a claim for [Kind.ClaimWith] and [Kind.ClaimNextWith].
type Claim[T any] struct {
	// Event is the claim event to apply.
	Event string
	// Owner names the executor taking the lease, such as a worker ID.
	Owner string
	// TTL is how long the lease lasts unless renewed with Heartbeat.
	TTL time.Duration
	// Change is written with the claim, in its transaction: Update can
	// record who took the process, Deadline sets the deadline of the
	// leased state, Labels, Progress, ExternalID and Checkpoint replace the
	// stored ones, and Messages are staged. Version and Lease make the
	// claim conditional, see [Change]. A duplicate claim ignores it.
	Change Change[T]
	// Filter narrows the processes ClaimNextWith considers. Claims by ID
	// ignore it.
	Filter Filter[T]
}

// Filter selects the processes [Kind.ClaimNextWith] may claim, besides the
// state and the lease. Subjects, Within, Has and SkipOverdue are conditions
// of the store's query: on PostgreSQL they run in the same indexed
// SELECT ... FOR UPDATE SKIP LOCKED as an unfiltered claim. Match is a Go
// predicate for what the database cannot decide, such as comparing
// versions, examined over at most Scan candidates that the other
// conditions already selected. With Match, the candidates of each subject
// are read on their own, so the backlog of other subjects costs nothing.
type Filter[T any] struct {
	// Subjects, when not empty, restricts the claim to processes with one
	// of these subjects, such as an executor's own ID and a shared queue.
	Subjects []string
	// Within, when not nil, restricts the claim to processes whose labels
	// are all among these, such as commands whose required capabilities an
	// executor has. A non-nil empty slice admits only unlabeled processes.
	Within []string
	// Has restricts the claim to processes that carry all these labels.
	Has []string
	// SkipOverdue skips processes whose deadline has passed, leaving them to
	// the sweeper's Deadline event, so that nothing is claimed after its
	// start-by time.
	SkipOverdue bool
	// Match, when set, must accept the process too. It sees the process
	// as stored and must be quick and free of effects: it may run more than
	// once per process.
	Match func(p Process[T]) bool
	// Scan caps how many candidates Match examines before ClaimNextWith
	// gives up with a [*ScanError], which matches ErrNoWork. Zero means 100.
	// It has no effect without Match.
	Scan int
	// After, when set, restricts the claim to processes whose ID sorts
	// after it. Pass ScanError.After to continue past candidates that Match
	// rejected, and start again from the empty cursor when a claim returns
	// ErrNoWork without a ScanError.
	After string
}

// ScanError reports that [Kind.ClaimNextWith] examined Filter.Scan
// candidates without a match while more may follow. It matches ErrNoWork.
type ScanError struct {
	// After is the ID of the last candidate examined: give it as
	// Filter.After to continue from there.
	After string
	err   error
}

func (e *ScanError) Error() string { return e.err.Error() + " within the scan limit" }

// Unwrap returns the ErrNoWork error.
func (e *ScanError) Unwrap() error { return e.err }

// selector is the untyped form of a Filter for the store.
type selector struct {
	subjects    []string
	within      []string // nil: any labels
	has         []string
	skipOverdue bool
	match       func(record) (bool, error)
	scan        int
	after       string
}

// admits reports whether r meets the filter's conditions besides Match.
// Stores check the state and the lease themselves.
func (s selector) admits(r record, now time.Time) bool {
	if r.ID <= s.after {
		return false
	}
	if len(s.subjects) != 0 && !slices.Contains(s.subjects, r.Subject) {
		return false
	}
	if s.within != nil {
		for _, l := range r.Labels {
			if !slices.Contains(s.within, l) {
				return false
			}
		}
	}
	for _, l := range s.has {
		if !slices.Contains(r.Labels, l) {
			return false
		}
	}
	return !s.skipOverdue || r.Deadline.IsZero() || now.Before(r.Deadline)
}

func (f Filter[T]) selector() (selector, error) {
	if f.Scan < 0 {
		return selector{}, invalid("negative Scan")
	}
	s := selector{
		subjects: slices.Compact(slices.Sorted(slices.Values(f.Subjects))),
		has:      f.Has, skipOverdue: f.SkipOverdue, scan: f.Scan, after: f.After,
	}
	if f.Within != nil {
		var err error
		if s.within, err = labels(f.Within); err != nil {
			return selector{}, err
		}
	}
	if s.has != nil {
		var err error
		if s.has, err = labels(f.Has); err != nil {
			return selector{}, err
		}
	}
	if s.scan == 0 {
		s.scan = 100
	}
	if m := f.Match; m != nil {
		s.match = func(r record) (bool, error) {
			p, err := decode[T](r)
			if err != nil {
				return false, err
			}
			return m(p), nil
		}
	}
	return s, nil
}

// Claim applies a claim event to the process for owner, with a lease that
// expires after ttl unless renewed. The returned process carries the new
// Lease; pass it to Heartbeat, Report and Leased events.
//
// A claim by the owner that holds the live lease and last applied the
// same event returns ErrDuplicate with the lease renewed to ttl, so a claim
// can be retried. From a leased state, a different claim event by that
// owner continues the lease under the same generation. A claim while
// another owner's lease is live returns ErrLeased.
func (k *Kind[T]) Claim(ctx context.Context, id, event, owner string, ttl time.Duration) (Process[T], error) {
	return k.ClaimWith(ctx, id, Claim[T]{Event: event, Owner: owner, TTL: ttl})
}

// ClaimNext claims the oldest process of the kind that the claim event
// applies to and that no live lease holds, as Claim does. Replicas calling
// it at once get different processes. It returns ErrNoWork when there is
// none.
func (k *Kind[T]) ClaimNext(ctx context.Context, event, owner string, ttl time.Duration) (Process[T], error) {
	return k.ClaimNextWith(ctx, Claim[T]{Event: event, Owner: owner, TTL: ttl})
}

// ClaimWith is Claim with a change written in the claim's transaction.
func (k *Kind[T]) ClaimWith(ctx context.Context, id string, c Claim[T]) (Process[T], error) {
	e, err := k.claimEvent(c)
	if err != nil {
		return Process[T]{}, err
	}
	return k.write(ctx, c.Event, lockID(k.s.kind, id), &c.Change, k.claim(e, c))
}

// ClaimNextWith is ClaimNext with a change written in the claim's
// transaction and a filter on the processes to consider, see [Filter].
func (k *Kind[T]) ClaimNextWith(ctx context.Context, c Claim[T]) (Process[T], error) {
	e, err := k.claimEvent(c)
	if err != nil {
		return Process[T]{}, err
	}
	sel, err := c.Filter.selector()
	if err != nil {
		return Process[T]{}, err
	}
	load := func(ctx context.Context, w writer, now time.Time) (record, error) {
		return w.next(ctx, k.s.kind, e.From, now, sel)
	}
	return k.write(ctx, c.Event, load, &c.Change, k.claim(e, c))
}

func (k *Kind[T]) claimEvent(c Claim[T]) (*Event, error) {
	e := k.s.events[c.Event]
	switch {
	case e == nil || !e.Claim:
		return nil, invalid("kind %q has no claim event %q", k.s.kind, c.Event)
	case c.Owner == "":
		return nil, invalid("empty lease owner")
	case c.TTL <= 0:
		return nil, invalid("lease ttl %v is not positive", c.TTL)
	}
	return e, nil
}

func (k *Kind[T]) claim(e *Event, c Claim[T]) edit {
	return func(cur, next *record, now time.Time) (*step, error) {
		held := cur.lease().Held(now)
		mine := held && cur.LeaseOwner == c.Owner
		if mine && cur.Event == e.Name {
			// A retried claim: renew the lease, change nothing else.
			next.LeaseExpires = now.Add(c.TTL)
			return &step{refuse: ErrDuplicate}, nil
		}
		if !e.allows(cur.State) {
			switch {
			case !cur.Ended.IsZero():
				return nil, ErrFinished
			case cur.Event == e.Name && cur.LeaseOwner != "":
				return nil, ErrLeased
			}
			return nil, ErrTransition
		}
		if held && !mine {
			return nil, ErrLeased
		}
		if c.Change.Lease != (Lease{}) &&
			(c.Change.Lease.Owner != cur.LeaseOwner || c.Change.Lease.Generation != cur.LeaseGeneration) {
			return nil, ErrStaleLease
		}
		if c.Change.Version != 0 && c.Change.Version != cur.Version {
			return nil, ErrConflict
		}
		next.LeaseOwner = c.Owner
		next.LeaseExpires = now.Add(c.TTL)
		if !mine {
			next.LeaseGeneration = cur.LeaseGeneration + 1
		}
		if !e.NoAttempt {
			next.Attempts = cur.Attempts + 1
		}
		return &step{event: e.Name, to: e.To, trigger: Signal}, nil
	}
}

// Transfer hands the lease from to the owner to, as when an executor's
// work moves to its new session, and returns the process with the new
// lease. The generation goes up, so the previous owner's heartbeats,
// reports and results are refused with ErrStaleLease from now on; the
// state, the attempts and the deadline stay. The lease expires after ttl
// unless renewed. Like Heartbeat, it accepts a lease that expired but was
// not yet taken over or acted on by the sweeper. It returns ErrStaleLease
// when from is not the current lease and ErrFinished when the process has
// ended.
func (k *Kind[T]) Transfer(ctx context.Context, id string, from Lease, to string, ttl time.Duration) (Process[T], error) {
	switch {
	case to == "":
		return Process[T]{}, invalid("empty lease owner")
	case ttl <= 0:
		return Process[T]{}, invalid("lease ttl %v is not positive", ttl)
	}
	return k.write(ctx, "transfer", lockID(k.s.kind, id), nil, func(cur, next *record, now time.Time) (*step, error) {
		if !cur.Ended.IsZero() {
			return nil, ErrFinished
		}
		if !current(cur, from) {
			return nil, ErrStaleLease
		}
		next.LeaseOwner = to
		next.LeaseGeneration = cur.LeaseGeneration + 1
		next.LeaseExpires = now.Add(ttl)
		return nil, nil
	})
}
