package tide

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
)

// State names a state of a process, such as "pending" or "running".
type State string

// Trigger says what fires an [Event].
type Trigger int

const (
	// Signal events are fired by the application with [Kind.Fire], such as a
	// human decision or an executor's result. Claim events are signals too,
	// fired with [Kind.Claim] and [Kind.ClaimNext].
	Signal Trigger = iota
	// Deadline events are fired by [Engine.Sweep] once the process's
	// deadline has passed. A state has at most one.
	Deadline
	// LeaseExpiry events are fired by [Engine.Sweep] once the lease of a
	// process in a leased state has expired without a result.
	LeaseExpiry
)

// String returns signal, deadline or lease-expiry.
func (t Trigger) String() string {
	switch t {
	case Signal:
		return "signal"
	case Deadline:
		return "deadline"
	case LeaseExpiry:
		return "lease-expiry"
	}
	return fmt.Sprintf("Trigger(%d)", int(t))
}

// Event is an allowed transition: it moves a process from any of the From
// states to the To state.
type Event struct {
	// Name identifies the event within its kind, such as "approve".
	Name string
	// From lists the states the event applies to. A final state cannot be
	// left, so it never appears here.
	From []State
	// To is the state the event enters.
	To State
	// On is what fires the event. The zero value is Signal.
	On Trigger
	// Claim makes the event acquire an execution lease: it is fired with
	// [Kind.Claim], [Kind.ClaimNext] or their With forms, increments the
	// lease generation and the attempt counter, and its To state is a
	// leased state. From a leased state, the owner that holds the live
	// lease continues it instead: the generation stays, so a reservation
	// such as a delivery can turn into an execution under one lease. Only
	// claim events and Leased events enter leased states.
	Claim bool
	// NoAttempt keeps a claim event from counting an attempt, for a
	// reservation that a later claim of the same owner turns into an
	// execution, such as a delivery awaiting acknowledgement.
	NoAttempt bool
	// Leased makes the event require the current lease, given in
	// Change.Lease: a result from an executor whose lease was taken over is
	// refused with ErrStaleLease. Its From states must be leased states.
	// A Leased event may enter another leased state, which keeps the lease.
	Leased bool
	// MaxAttempts restricts a LeaseExpiry event to processes with fewer
	// attempts, so that a retry event gives way to the next LeaseExpiry event
	// of its state, such as one that enters a reconcile state. Zero means no
	// limit; the last LeaseExpiry event of a state must have none.
	MaxAttempts int
}

// Spec defines a kind of process: its data type, its states and the events
// that move it between them. [Register] validates it.
type Spec[T any] struct {
	// Kind names the kind, such as "approval". Processes of different kinds
	// can share a table; keys are unique within a kind.
	Kind string
	// States lists every state.
	States []State
	// Initial is the state that Start enters.
	Initial State
	// Final lists the terminal states. A process that enters one is
	// finished: its deadline and lease are cleared, and no event moves it
	// again.
	Final []State
	// Reconcile lists the states that mean an external side effect may or
	// may not have happened. No claim event may leave them, so a step is
	// never executed again automatically: the application resolves the
	// outcome with a signal.
	Reconcile []State
	// Canceled is the final state that [Kind.Cancel] enters from any state
	// that is not final. Empty disables Cancel. The event is named "cancel",
	// so no event of the spec may have that name.
	Canceled State
	// Events lists the allowed transitions.
	Events []Event
	// Timeouts sets the deadline of a state that has a Deadline event when
	// the transition into it, or Start, gives none and DeadlineFor returns
	// zero: the deadline is then the transition time plus the duration.
	Timeouts map[State]time.Duration
	// DeadlineFor, when set, computes the deadline of a state that has a
	// Deadline event when the transition into it, or Start, gives none,
	// including the transitions the sweeper fires. It sees the process in
	// its new state with its new data, so a process can keep an absolute
	// deadline of its own, such as a start-by time stored in its data,
	// across retries. Zero falls back to Timeouts. Keep it pure and fast.
	DeadlineFor func(e Entry[T]) time.Time
	// OnEntry runs inside the transaction after every transition and after
	// Start, with the process in its new state, the state it left and the
	// lease it had. It can write the application's own rows in the same
	// transaction, and the messages it returns are staged with the
	// transition's. An error rolls the transition back. Keep it fast and
	// free of external effects: it may run again when the transaction is
	// retried.
	OnEntry func(ctx context.Context, e Entry[T]) ([]dove.Message, error)
	// OnEnter is OnEntry with the new process only. Set at most one of
	// them.
	//
	// Deprecated: use OnEntry, which also gets the previous state and
	// lease.
	OnEnter func(ctx context.Context, p Process[T]) ([]dove.Message, error)
}

// CancelEvent is the name of the event that [Kind.Cancel] applies.
const CancelEvent = "cancel"

// spec is the validated, untyped form of a Spec.
type spec struct {
	kind      string
	states    map[State]bool
	initial   State
	final     map[State]bool
	reconcile map[State]bool
	leased    map[State]bool
	canceled  State
	events    map[string]*Event
	deadline  map[State]*Event   // the Deadline event of each state
	expiry    map[State][]*Event // the LeaseExpiry events of each state, in order
	timeouts  map[State]time.Duration
}

func invalid(format string, args ...any) error {
	return errs.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

func compile[T any](s Spec[T]) (*spec, error) {
	c := &spec{
		kind:      s.Kind,
		states:    map[State]bool{},
		initial:   s.Initial,
		final:     map[State]bool{},
		reconcile: map[State]bool{},
		leased:    map[State]bool{},
		canceled:  s.Canceled,
		events:    map[string]*Event{},
		deadline:  map[State]*Event{},
		expiry:    map[State][]*Event{},
		timeouts:  map[State]time.Duration{},
	}
	if s.Kind == "" {
		return nil, invalid("spec has no kind")
	}
	if s.OnEnter != nil && s.OnEntry != nil {
		return nil, invalid("kind %q: both OnEnter and OnEntry set", s.Kind)
	}
	fail := func(format string, args ...any) error {
		return invalid("kind %q: "+format, append([]any{s.Kind}, args...)...)
	}
	for _, st := range s.States {
		if st == "" {
			return nil, fail("empty state name")
		}
		if c.states[st] {
			return nil, fail("state %q listed twice", st)
		}
		c.states[st] = true
	}
	known := func(what string, st State) error {
		if !c.states[st] {
			return fail("%s %q is not a listed state", what, st)
		}
		return nil
	}
	if err := known("initial state", s.Initial); err != nil {
		return nil, err
	}
	for _, st := range s.Final {
		if err := known("final state", st); err != nil {
			return nil, err
		}
		c.final[st] = true
	}
	if c.final[s.Initial] {
		return nil, fail("initial state %q is final", s.Initial)
	}
	for _, st := range s.Reconcile {
		if err := known("reconcile state", st); err != nil {
			return nil, err
		}
		if c.final[st] {
			return nil, fail("reconcile state %q is final", st)
		}
		c.reconcile[st] = true
	}
	if s.Canceled != "" && !c.final[s.Canceled] {
		return nil, fail("canceled state %q is not final", s.Canceled)
	}
	for i := range s.Events {
		e := s.Events[i]
		e.From = slices.Clone(e.From)
		if e.Name == "" {
			return nil, fail("event %d has no name", i)
		}
		if c.events[e.Name] != nil {
			return nil, fail("event %q defined twice", e.Name)
		}
		if e.Name == CancelEvent && s.Canceled != "" {
			return nil, fail("event %q is reserved for Cancel", e.Name)
		}
		if len(e.From) == 0 {
			return nil, fail("event %q has no From state", e.Name)
		}
		for _, st := range e.From {
			if err := known("event "+e.Name+" from", st); err != nil {
				return nil, err
			}
			if c.final[st] {
				return nil, fail("event %q leaves final state %q", e.Name, st)
			}
		}
		if err := known("event "+e.Name+" to", e.To); err != nil {
			return nil, err
		}
		if e.On < Signal || e.On > LeaseExpiry {
			return nil, fail("event %q has an unknown trigger", e.Name)
		}
		if e.On != Signal && (e.Claim || e.Leased) {
			return nil, fail("%s event %q cannot claim or require a lease", e.On, e.Name)
		}
		if e.Claim && e.Leased {
			return nil, fail("event %q both claims and requires a lease", e.Name)
		}
		if e.NoAttempt && !e.Claim {
			return nil, fail("event %q: NoAttempt applies only to claim events", e.Name)
		}
		if e.MaxAttempts < 0 || (e.MaxAttempts != 0 && e.On != LeaseExpiry) {
			return nil, fail("event %q: MaxAttempts applies only to LeaseExpiry events", e.Name)
		}
		if e.Claim {
			if c.final[e.To] {
				return nil, fail("claim event %q enters final state %q", e.Name, e.To)
			}
			c.leased[e.To] = true
		}
		c.events[e.Name] = &e
	}
	// Second pass: rules that depend on the set of leased states.
	for _, e := range sortedEvents(c.events) {
		if c.leased[e.To] && !e.Claim && !e.Leased {
			return nil, fail("event %q enters leased state %q without claiming or holding the lease", e.Name, e.To)
		}
		for _, st := range e.From {
			if e.Claim && c.reconcile[st] {
				return nil, fail("claim event %q would execute again from reconcile state %q", e.Name, st)
			}
			if (e.Leased || e.On == LeaseExpiry) && !c.leased[st] {
				return nil, fail("event %q needs a lease but %q is not a leased state", e.Name, st)
			}
		}
	}
	if c.leased[s.Initial] {
		return nil, fail("initial state %q is a leased state", s.Initial)
	}
	for _, e := range orderedEvents(s.Events, c.events) {
		for _, st := range e.From {
			switch e.On {
			case Deadline:
				if other := c.deadline[st]; other != nil {
					return nil, fail("state %q has two deadline events, %q and %q", st, other.Name, e.Name)
				}
				c.deadline[st] = e
			case LeaseExpiry:
				c.expiry[st] = append(c.expiry[st], e)
			}
		}
	}
	for st, events := range c.expiry {
		if events[len(events)-1].MaxAttempts != 0 {
			return nil, fail("the last lease-expiry event of state %q must not limit attempts", st)
		}
	}
	for st, d := range s.Timeouts {
		if c.deadline[st] == nil {
			return nil, fail("timeout for state %q, which has no deadline event", st)
		}
		if d <= 0 {
			return nil, fail("timeout for state %q is not positive", st)
		}
		c.timeouts[st] = d
	}
	return c, nil
}

func sortedEvents(m map[string]*Event) []*Event {
	out := make([]*Event, 0, len(m))
	for _, e := range m {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b *Event) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// orderedEvents returns the compiled events in declaration order.
func orderedEvents(declared []Event, m map[string]*Event) []*Event {
	out := make([]*Event, 0, len(declared))
	for _, e := range declared {
		out = append(out, m[e.Name])
	}
	return out
}

// allows reports whether e applies in state st.
func (e *Event) allows(st State) bool { return slices.Contains(e.From, st) }

// deadlineStates and expiryStates list the states the sweeper looks at.
func (c *spec) deadlineStates() []State { return sortedKeys(c.deadline) }

func (c *spec) expiryStates() []State { return sortedKeys(c.expiry) }

func sortedKeys[V any](m map[State]V) []State {
	out := make([]State, 0, len(m))
	for st := range m {
		out = append(out, st)
	}
	slices.Sort(out)
	return out
}
