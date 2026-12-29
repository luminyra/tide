package tide

import (
	"encoding/json/v2"
	"slices"
	"time"

	"github.com/luminyra/dove"
)

// Process is one process instance as stored, with its data decoded.
type Process[T any] struct {
	// ID identifies the process. Start generates a time-ordered UUID unless
	// Start.ID gives one.
	ID string
	// Kind is the kind's name.
	Kind string
	// Key is the idempotency key, unique within the kind. Start without a
	// key uses the ID.
	Key string
	// Subject is what the process is about, such as the user who must
	// decide, for listing with Query.Subject. It may be empty.
	Subject string
	// Labels are indexed tags of the process, sorted and without
	// duplicates, such as the capabilities an executor needs. ClaimNextWith
	// selects by them, see [Filter].
	Labels []string
	// State is the current state.
	State State
	// Event is the last event applied; Start leaves it empty.
	Event string
	// Version increases with every write. Pass it in Change.Version to make
	// a transition conditional on it.
	Version int64
	// Data is the application's typed data.
	Data T
	// Deadline is when the state's Deadline event fires. Zero means none.
	Deadline time.Time
	// Lease is the current execution lease. Its Owner is empty when no
	// executor holds the process; its Generation stays at the last claim's.
	Lease Lease
	// Attempts counts claims.
	Attempts int
	// Progress is the last progress reported, as JSON, or nil.
	Progress []byte
	// ExternalID identifies the request made to an external system, such
	// as a remote job ID, so that an unknown outcome can be reconciled.
	ExternalID string
	// Checkpoint is the last point the executor confirmed, such as
	// "submitted".
	Checkpoint string
	// Result is the result, as JSON, or nil.
	Result []byte
	// Reason says why the process ended, Change.Reason or the event's name.
	Reason string
	// Created, Updated and Ended are the times of Start, of the last write
	// and of entering a final state. Ended is zero until then.
	Created, Updated, Ended time.Time
}

// Finished reports whether the process is in a final state.
func (p Process[T]) Finished() bool { return !p.Ended.IsZero() }

// Lease is an execution lease: the right of one executor to run the current
// attempt. Results and progress carry it, and are refused when a later
// claim has replaced it.
type Lease struct {
	// Owner names the executor, such as a worker ID.
	Owner string
	// Generation increases with every claim of the process.
	Generation int64
	// Expires is when the lease ends unless renewed with Heartbeat.
	Expires time.Time
}

// Held reports whether an owner holds the lease at now.
func (l Lease) Held(now time.Time) bool { return l.Owner != "" && now.Before(l.Expires) }

// Start describes a new process.
type Start[T any] struct {
	// Key is the idempotency key: Start with a key that a process of the
	// kind already has returns that process and ErrDuplicate. Empty uses the
	// generated ID, so every Start creates a process.
	Key string
	// ID overrides the generated ID. IDs order List results, so prefer the
	// generated, time-ordered ones.
	ID string
	// Subject is stored for listing, see Process.Subject.
	Subject string
	// Labels are stored for claiming, see Process.Labels. Order and
	// duplicates do not matter; empty labels are invalid.
	Labels []string
	// Data is the initial data.
	Data T
	// Deadline is when the initial state's Deadline event fires. Zero uses
	// Spec.DeadlineFor or the state's timeout from Spec.Timeouts, if any.
	Deadline time.Time
	// Messages are staged in the same transaction.
	Messages []dove.Message
}

// Change carries what a transition writes besides the new state. The zero
// value changes nothing else.
type Change[T any] struct {
	// Version, when not zero, must be the process's current version, or the
	// transition fails with ErrConflict.
	Version int64
	// Lease is the executor's lease, required by Leased events. On a claim
	// it is optional: when not zero, the claim fails with ErrStaleLease
	// unless Owner and Generation are the process's current ones.
	Lease Lease
	// Update modifies the data. An error aborts the transition and is
	// returned as it is.
	Update func(*T) error
	// Deadline is when the new state's Deadline event fires. Zero uses
	// Spec.DeadlineFor, then the state's timeout from Spec.Timeouts; without
	// either, the transition clears the deadline.
	Deadline time.Time
	// Labels, when not nil, replace the stored labels; an empty, non-nil
	// slice clears them.
	Labels []string
	// Result, when not nil, is stored as the result, encoded as JSON.
	Result any
	// Progress, when not nil, is stored as the progress, encoded as JSON.
	Progress any
	// ExternalID and Checkpoint, when not empty, replace the stored ones.
	ExternalID, Checkpoint string
	// Reason is stored when the transition ends the process. Empty stores
	// the event's name.
	Reason string
	// Messages are staged in the same transaction, so they are published if
	// and only if the transition commits.
	Messages []dove.Message
}

// Report is what an executor records under its lease without changing the
// state: progress, the external request ID before making the request, and
// the points it has confirmed.
type Report struct {
	// Progress, when not nil, is stored as the progress, encoded as JSON.
	Progress any
	// ExternalID and Checkpoint, when not empty, replace the stored ones.
	ExternalID, Checkpoint string
}

// Query selects processes of a kind for [Kind.List].
type Query struct {
	// States restricts the result to these states. Empty means any.
	States []State
	// Subject, when not empty, restricts the result to that subject.
	Subject string
	// LeaseOwner, when not empty, restricts the result to processes whose
	// lease that owner holds or held last without anyone taking it over:
	// the lease may have expired, but the sweeper has not acted on it yet.
	LeaseOwner string
	// LeaseExpiresBy selects leases expiring at or before this time.
	// Zero disables the filter.
	LeaseExpiresBy time.Time
	// After is the cursor of the page to return, Page.Next of the previous
	// one. Empty starts at the first page.
	After string
	// Limit caps the page size. Zero means 50; at most 1000.
	Limit int
}

// WithLeaseExpiresBy returns a copy of q with the lease expiry filter set.
func (q Query) WithLeaseExpiresBy(at time.Time) Query {
	q.LeaseExpiresBy = at
	return q
}

// Page is one page of processes, oldest first. Next is empty on the last page.
type Page[T any] struct {
	Items []Process[T]
	Next  string
}

// record is a process in its stored, untyped form.
type record struct {
	ID, Kind, Key, Subject  string
	Labels                  []string
	State                   State
	Event                   string
	Version                 int64
	Data                    []byte
	Deadline                time.Time
	LeaseOwner              string
	LeaseGeneration         int64
	LeaseExpires            time.Time
	Attempts                int
	Progress                []byte
	ExternalID, Checkpoint  string
	Result                  []byte
	Reason                  string
	Created, Updated, Ended time.Time
}

func (r record) lease() Lease {
	return Lease{Owner: r.LeaseOwner, Generation: r.LeaseGeneration, Expires: r.LeaseExpires}
}

func decode[T any](r record) (Process[T], error) {
	p := Process[T]{
		ID: r.ID, Kind: r.Kind, Key: r.Key, Subject: r.Subject, Labels: slices.Clone(r.Labels), State: r.State, Event: r.Event,
		Version: r.Version, Deadline: r.Deadline, Lease: r.lease(), Attempts: r.Attempts,
		Progress: r.Progress, ExternalID: r.ExternalID, Checkpoint: r.Checkpoint, Result: r.Result,
		Reason: r.Reason, Created: r.Created, Updated: r.Updated, Ended: r.Ended,
	}
	if len(p.Labels) == 0 {
		p.Labels = nil
	}
	if len(r.Data) != 0 {
		if err := json.Unmarshal(r.Data, &p.Data); err != nil {
			return p, invalid("decode data of %s %s: %v", r.Kind, r.ID, err)
		}
	}
	return p, nil
}

func encodeJSON(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, invalid("encode JSON: %v", err)
	}
	return b, nil
}

// labels returns ls sorted and without duplicates, never nil.
func labels(ls []string) ([]string, error) {
	out := make([]string, 0, len(ls))
	for _, l := range ls {
		if l == "" {
			return nil, invalid("empty label")
		}
		out = append(out, l)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// Entry describes a process entering a state, for Spec.OnEntry and
// Spec.DeadlineFor. Start enters the initial state from the empty state.
type Entry[T any] struct {
	// Process is the process in its new state. Within Spec.DeadlineFor its
	// Deadline is not set yet.
	Process[T]
	// From is the state the process left; empty for Start.
	From State
	// PrevLease is the lease before the transition. A transition out of a
	// leased state clears Process.Lease.Owner; PrevLease still names the
	// executor that held it, such as the one to tell about a cancellation.
	PrevLease Lease
	// Trigger is what fired the event: Signal for Start, Fire, Cancel and
	// claims, Deadline or LeaseExpiry for the sweeper.
	Trigger Trigger
}
