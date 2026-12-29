// Package tidetest checks that a tide.Store keeps the guarantees of
// github.com/luminyra/tide: compare-and-set transitions, signals racing
// deadlines, lease generations, final states and restarts. tide runs it
// against its memory store, SQLite and PostgreSQL.
package tidetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
)

// Harness supplies the stores under test.
type Harness struct {
	// Store returns an empty store.
	Store func(t *testing.T) tide.Store
	// Reopen returns a second store on the same data, as a restarted
	// program would open. Nil reuses the store.
	Reopen func(t *testing.T, s tide.Store) tide.Store
	// Staged returns the messages that committed transitions staged, in
	// order. Nil skips the checks of staged messages.
	Staged func(t *testing.T, s tide.Store) []dove.Message
}

// Clock is a manual clock for Config.Now.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a clock at a fixed instant.
func NewClock() *Clock {
	return &Clock{now: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)}
}

// Now returns the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Approval is the data of the approval kind of the suite.
type Approval struct {
	Action   string `json:"action"`
	Approver string `json:"approver,omitempty"`
}

// Job is the data of the job kind of the suite.
type Job struct {
	Command string `json:"command"`
}

// ApprovalSpec waits for a decision with a one-hour timeout.
func ApprovalSpec() tide.Spec[Approval] {
	return tide.Spec[Approval]{
		Kind:     "approval",
		States:   []tide.State{"pending", "approved", "rejected", "expired", "canceled"},
		Initial:  "pending",
		Final:    []tide.State{"approved", "rejected", "expired", "canceled"},
		Canceled: "canceled",
		Events: []tide.Event{
			{Name: "approve", From: []tide.State{"pending"}, To: "approved"},
			{Name: "reject", From: []tide.State{"pending"}, To: "rejected"},
			{Name: "remind", From: []tide.State{"pending"}, To: "pending"},
			{Name: "expire", From: []tide.State{"pending"}, To: "expired", On: tide.Deadline},
		},
		Timeouts: map[tide.State]time.Duration{"pending": time.Hour},
	}
}

// JobSpec runs a non-idempotent step on a remote executor: an expired lease
// is retried until the second attempt, then the outcome is unknown.
func JobSpec() tide.Spec[Job] {
	return tide.Spec[Job]{
		Kind:      "job",
		States:    []tide.State{"queued", "running", "succeeded", "failed", "unknown", "review", "canceled"},
		Initial:   "queued",
		Final:     []tide.State{"succeeded", "failed", "review", "canceled"},
		Reconcile: []tide.State{"unknown"},
		Canceled:  "canceled",
		Events: []tide.Event{
			{Name: "start", From: []tide.State{"queued"}, To: "running", Claim: true},
			{Name: "succeed", From: []tide.State{"running"}, To: "succeeded", Leased: true},
			{Name: "fail", From: []tide.State{"running"}, To: "failed", Leased: true},
			{Name: "retry", From: []tide.State{"running"}, To: "queued", On: tide.LeaseExpiry, MaxAttempts: 2},
			{Name: "lost", From: []tide.State{"running"}, To: "unknown", On: tide.LeaseExpiry},
			{Name: "confirm", From: []tide.State{"unknown"}, To: "succeeded"},
			{Name: "deny", From: []tide.State{"unknown"}, To: "failed"},
			{Name: "escalate", From: []tide.State{"unknown"}, To: "review"},
		},
	}
}

// Command is the data of the command kind of the suite: work routed to
// executors by subject and labels, which must start by StartBy.
type Command struct {
	// MinVersion is the executor version the command needs.
	MinVersion int       `json:"min_version,omitempty"`
	StartBy    time.Time `json:"start_by,omitzero"`
	Holder     string    `json:"holder,omitempty"`
}

// CommandSpec delivers a command under a lease that is not an attempt,
// which the executor's acknowledgement continues as an execution. A
// command that returns to the queue keeps its own start-by deadline.
func CommandSpec() tide.Spec[Command] {
	return tide.Spec[Command]{
		Kind:     "command",
		States:   []tide.State{"queued", "delivered", "running", "done", "failed", "expired", "canceled"},
		Initial:  "queued",
		Final:    []tide.State{"done", "failed", "expired", "canceled"},
		Canceled: "canceled",
		Events: []tide.Event{
			{Name: "deliver", From: []tide.State{"queued"}, To: "delivered", Claim: true, NoAttempt: true},
			{Name: "redeliver", From: []tide.State{"delivered"}, To: "queued", On: tide.LeaseExpiry},
			{Name: "ack", From: []tide.State{"delivered"}, To: "running", Claim: true},
			{Name: "pause", From: []tide.State{"running"}, To: "delivered", Leased: true},
			{Name: "finish", From: []tide.State{"running"}, To: "done", Leased: true},
			{Name: "retry", From: []tide.State{"running"}, To: "queued", On: tide.LeaseExpiry, MaxAttempts: 3},
			{Name: "exhaust", From: []tide.State{"running"}, To: "failed", On: tide.LeaseExpiry},
			{Name: "expire", From: []tide.State{"queued"}, To: "expired", On: tide.Deadline},
		},
		DeadlineFor: func(e tide.Entry[Command]) time.Time {
			if e.State == "queued" {
				return e.Data.StartBy
			}
			return time.Time{}
		},
	}
}

// entered is an Entry as the command kind's OnEntry saw it.
type entered struct {
	from, to tide.State
	prev     string
	trigger  tide.Trigger
}

type env struct {
	t         *testing.T
	h         Harness
	store     tide.Store
	clock     *Clock
	engine    *tide.Engine
	approvals *tide.Kind[Approval]
	jobs      *tide.Kind[Job]
	commands  *tide.Kind[Command]
	observed  atomic.Int64

	mu      sync.Mutex
	entries []entered
}

func newEnv(t *testing.T, h Harness) *env {
	e := &env{t: t, h: h, store: h.Store(t), clock: NewClock()}
	e.open(e.store)
	return e
}

// open starts an engine on s, as a program does at startup.
func (e *env) open(s tide.Store) {
	t := e.t
	engine, err := tide.New(s, tide.Config{
		Now:        e.clock.Now,
		SweepBatch: 2,
		Observe:    func(context.Context, tide.Transition) { e.observed.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	e.engine = engine
	e.approvals = tide.MustRegister(engine, ApprovalSpec())
	e.jobs = tide.MustRegister(engine, JobSpec())
	spec := CommandSpec()
	spec.OnEntry = func(_ context.Context, en tide.Entry[Command]) ([]dove.Message, error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.entries = append(e.entries, entered{from: en.From, to: en.State, prev: en.PrevLease.Owner, trigger: en.Trigger})
		return nil, nil
	}
	e.commands = tide.MustRegister(engine, spec)
}

func (e *env) startApproval(key string) tide.Process[Approval] {
	e.t.Helper()
	p, err := e.approvals.Start(e.t.Context(), tide.Start[Approval]{Key: key, Subject: "alice", Data: Approval{Action: "deploy"}})
	if err != nil {
		e.t.Fatal(err)
	}
	return p
}

func (e *env) startJob(key string) tide.Process[Job] {
	e.t.Helper()
	p, err := e.jobs.Start(e.t.Context(), tide.Start[Job]{Key: key, Data: Job{Command: "send"}})
	if err != nil {
		e.t.Fatal(err)
	}
	return p
}

func (e *env) sweep() int {
	e.t.Helper()
	n, err := e.engine.Sweep(e.t.Context())
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error %v, want %v", err, target)
	}
}

func wantState[T any](t *testing.T, p tide.Process[T], st tide.State) {
	t.Helper()
	if p.State != st {
		t.Fatalf("state %q, want %q", p.State, st)
	}
}

// Run runs the suite.
func Run(t *testing.T, h Harness) {
	tests := []struct {
		name string
		fn   func(*testing.T, *env)
	}{
		{"StartIsIdempotentByKey", testStart},
		{"SignalsAndRefusals", testSignals},
		{"VersionCheck", testVersion},
		{"DeadlineFires", testDeadline},
		{"SignalWinsOverLaterDeadline", testSignalBeatsDeadline},
		{"ConcurrentSignals", testConcurrentSignals},
		{"ConcurrentSignalAndDeadline", testConcurrentSignalAndDeadline},
		{"LeaseLifecycle", testLease},
		{"StaleLeaseRejected", testStaleLease},
		{"LeaseExpiryRetriesThenReconciles", testReconcile},
		{"CancelIsFinal", testCancel},
		{"ClaimNext", testClaimNext},
		{"ClaimNextFiltered", testClaimFilter},
		{"ClaimNextOfSubjects", testClaimSubjects},
		{"ConcurrentFilteredClaims", testConcurrentFilteredClaims},
		{"LeaseContinuesAndTransfers", testLeaseContinues},
		{"RequeueKeepsOwnDeadline", testOwnDeadline},
		{"ConcurrentClaimNext", testConcurrentClaimNext},
		{"List", testList},
		{"HooksAndMessages", testHooks},
		{"RestartContinues", testRestart},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.fn(t, newEnv(t, h)) })
	}
}

func testStart(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("req-1")
	wantState(t, p, "pending")
	if p.Version != 1 || p.Key != "req-1" || p.Subject != "alice" || p.Data.Action != "deploy" || p.Event != "" {
		t.Fatalf("started %+v", p)
	}
	if want := e.clock.Now().Add(time.Hour); !p.Deadline.Equal(want) {
		t.Fatalf("deadline %v, want %v", p.Deadline, want)
	}
	again, err := e.approvals.Start(ctx, tide.Start[Approval]{Key: "req-1", Data: Approval{Action: "other"}})
	wantErr(t, err, tide.ErrDuplicate)
	if again.ID != p.ID || again.Data.Action != "deploy" {
		t.Fatalf("duplicate start returned %+v", again)
	}
	got, err := e.approvals.Get(ctx, p.ID)
	if err != nil || got.ID != p.ID || !got.Created.Equal(p.Created) {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	byKey, err := e.approvals.ByKey(ctx, "req-1")
	if err != nil || byKey.ID != p.ID {
		t.Fatalf("ByKey = %+v, %v", byKey, err)
	}
	// Keys are unique per kind, not across kinds.
	j := e.startJob("req-1")
	if j.ID == p.ID {
		t.Fatal("job reused the approval")
	}
	if _, err := e.jobs.Get(ctx, p.ID); !errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("job Get of approval ID: %v", err)
	}
	if _, err := e.approvals.ByKey(ctx, "nope"); !errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("ByKey of a missing key: %v", err)
	}
	// Without a key every Start creates a process, keyed by its ID.
	a, b := e.startApproval(""), e.startApproval("")
	if a.ID == b.ID || a.Key != a.ID {
		t.Fatalf("keyless starts %q %q key %q", a.ID, b.ID, a.Key)
	}
	// A caller-supplied ID and deadline.
	at := e.clock.Now().Add(5 * time.Minute)
	c, err := e.approvals.Start(ctx, tide.Start[Approval]{ID: "custom-id", Deadline: at})
	if err != nil || c.ID != "custom-id" || !c.Deadline.Equal(at) {
		t.Fatalf("custom start %+v, %v", c, err)
	}
	// Another start with the same ID but a new key is invalid, in any kind,
	// and leaves the store usable.
	if _, err := e.approvals.Start(ctx, tide.Start[Approval]{ID: "custom-id", Key: "other"}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("duplicate ID: %v", err)
	}
	if _, err := e.jobs.Start(ctx, tide.Start[Job]{ID: "custom-id"}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("duplicate ID in another kind: %v", err)
	}
	if _, err := e.jobs.Start(ctx, tide.Start[Job]{Deadline: at}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("deadline in a state without deadline event: %v", err)
	}
}

func testSignals(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("")
	p, err := e.approvals.Fire(ctx, p.ID, "remind", tide.Change[Approval]{Deadline: e.clock.Now().Add(10 * time.Minute)})
	if err != nil || p.Version != 2 || p.Event != "remind" || !p.Deadline.Equal(e.clock.Now().Add(10*time.Minute)) {
		t.Fatalf("remind = %+v, %v", p, err)
	}
	p, err = e.approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{
		Update: func(a *Approval) error { a.Approver = "bob"; return nil },
		Result: map[string]string{"by": "bob"},
		Reason: "looks good",
	})
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, p, "approved")
	if !p.Finished() || p.Data.Approver != "bob" || string(p.Result) != `{"by":"bob"}` || p.Reason != "looks good" ||
		!p.Deadline.IsZero() || !p.Ended.Equal(e.clock.Now()) {
		t.Fatalf("approved %+v", p)
	}
	// The same decision again is a duplicate and changes nothing.
	dup, err := e.approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{Update: func(a *Approval) error { a.Approver = "carol"; return nil }})
	wantErr(t, err, tide.ErrDuplicate)
	if dup.Version != p.Version || dup.Data.Approver != "bob" {
		t.Fatalf("duplicate changed the process: %+v", dup)
	}
	// Another decision after the end is refused with the outcome.
	late, err := e.approvals.Fire(ctx, p.ID, "reject", tide.Change[Approval]{})
	wantErr(t, err, tide.ErrFinished)
	wantState(t, late, "approved")

	// The reason defaults to the event, and Update errors abort.
	q := e.startApproval("")
	boom := errors.New("boom")
	if _, err := e.approvals.Fire(ctx, q.ID, "reject", tide.Change[Approval]{Update: func(*Approval) error { return boom }}); !errors.Is(err, boom) {
		t.Fatalf("update error: %v", err)
	}
	q, err = e.approvals.Fire(ctx, q.ID, "reject", tide.Change[Approval]{})
	if err != nil || q.Reason != "reject" || q.Version != 2 {
		t.Fatalf("reject = %+v, %v", q, err)
	}
	// A deadline for a final state is invalid.
	r := e.startApproval("")
	if _, err := e.approvals.Fire(ctx, r.ID, "approve", tide.Change[Approval]{Deadline: e.clock.Now()}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("final deadline: %v", err)
	}
	// Unknown events, deadline events and claim events cannot be fired.
	for _, name := range []string{"nope", "expire"} {
		if _, err := e.approvals.Fire(ctx, r.ID, name, tide.Change[Approval]{}); !errors.Is(err, tide.ErrInvalid) {
			t.Fatalf("Fire(%s): %v", name, err)
		}
	}
	j := e.startJob("")
	if _, err := e.jobs.Fire(ctx, j.ID, "start", tide.Change[Job]{}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("Fire(claim): %v", err)
	}
	// An event the state does not allow.
	if _, err := e.jobs.Fire(ctx, j.ID, "confirm", tide.Change[Job]{}); !errors.Is(err, tide.ErrTransition) {
		t.Fatalf("confirm from queued: %v", err)
	}
	if _, err := e.approvals.Fire(ctx, "missing", "approve", tide.Change[Approval]{}); !errors.Is(err, tide.ErrNotFound) {
		t.Fatalf("missing process: %v", err)
	}
}

func testVersion(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("")
	if _, err := e.approvals.Fire(ctx, p.ID, "remind", tide.Change[Approval]{Version: p.Version + 1}); !errors.Is(err, tide.ErrConflict) {
		t.Fatalf("wrong version: %v", err)
	}
	p, err := e.approvals.Fire(ctx, p.ID, "remind", tide.Change[Approval]{Version: p.Version})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.approvals.Cancel(ctx, p.ID, tide.Change[Approval]{Version: 1}); !errors.Is(err, tide.ErrConflict) {
		t.Fatalf("cancel with wrong version: %v", err)
	}
}

func testDeadline(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("")
	e.clock.Advance(59 * time.Minute)
	if n := e.sweep(); n != 0 {
		t.Fatalf("swept %d before the deadline", n)
	}
	e.clock.Advance(time.Minute)
	if n := e.sweep(); n != 1 {
		t.Fatalf("swept %d at the deadline", n)
	}
	p, err := e.approvals.Get(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, p, "expired")
	if p.Event != "expire" || p.Reason != "expire" {
		t.Fatalf("expired %+v", p)
	}
	// The decision that arrives late loses.
	late, err := e.approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{})
	wantErr(t, err, tide.ErrFinished)
	wantState(t, late, "expired")
	if n := e.sweep(); n != 0 {
		t.Fatalf("swept %d again", n)
	}
	// More due processes than one batch.
	for range 5 {
		e.startApproval("")
	}
	e.clock.Advance(2 * time.Hour)
	if n := e.sweep(); n != 5 {
		t.Fatalf("swept %d of 5", n)
	}
}

func testSignalBeatsDeadline(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("")
	e.clock.Advance(30 * time.Minute)
	if _, err := e.approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Hour)
	if n := e.sweep(); n != 0 {
		t.Fatalf("swept %d after the decision", n)
	}
	got, _ := e.approvals.Get(ctx, p.ID)
	wantState(t, got, "approved")
}

func testConcurrentSignals(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("")
	const n = 8
	var wg sync.WaitGroup
	var applied, duplicate atomic.Int32
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			_, err := e.approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{
				Update: func(a *Approval) error { a.Approver = fmt.Sprint("approver-", i); return nil },
			})
			switch {
			case err == nil:
				applied.Add(1)
			case errors.Is(err, tide.ErrDuplicate):
				duplicate.Add(1)
			default:
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if applied.Load() != 1 || duplicate.Load() != n-1 {
		t.Fatalf("%d applied, %d duplicates", applied.Load(), duplicate.Load())
	}
	got, _ := e.approvals.Get(ctx, p.ID)
	if got.Version != 2 {
		t.Fatalf("version %d after one transition", got.Version)
	}
}

func testConcurrentSignalAndDeadline(t *testing.T, e *env) {
	ctx := t.Context()
	const n = 6
	ids := make([]string, n)
	for i := range ids {
		ids[i] = e.startApproval("").ID
	}
	e.clock.Advance(time.Hour)
	var wg sync.WaitGroup
	var approved atomic.Int32
	wg.Go(func() {
		if _, err := e.engine.Sweep(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, id := range ids {
		wg.Go(func() {
			_, err := e.approvals.Fire(ctx, id, "approve", tide.Change[Approval]{})
			switch {
			case err == nil:
				approved.Add(1)
			case !errors.Is(err, tide.ErrFinished):
				t.Error(err)
			}
		})
	}
	wg.Wait()
	e.sweep()
	expired := 0
	for _, id := range ids {
		p, err := e.approvals.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if p.Version != 2 {
			t.Fatalf("%s has version %d: two transitions applied", id, p.Version)
		}
		if p.State == "expired" {
			expired++
		}
	}
	if expired+int(approved.Load()) != n {
		t.Fatalf("%d expired and %d approved of %d", expired, approved.Load(), n)
	}
}

func testLease(t *testing.T, e *env) {
	ctx := t.Context()
	j := e.startJob("")
	if _, err := e.jobs.Claim(ctx, j.ID, "succeed", "w1", time.Minute); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("claim with a non-claim event: %v", err)
	}
	if _, err := e.jobs.Claim(ctx, j.ID, "start", "", time.Minute); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("claim without owner: %v", err)
	}
	if _, err := e.jobs.Claim(ctx, j.ID, "start", "w1", 0); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("claim without ttl: %v", err)
	}
	p, err := e.jobs.Claim(ctx, j.ID, "start", "w1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, p, "running")
	if p.Lease.Owner != "w1" || p.Lease.Generation != 1 || p.Attempts != 1 || !p.Lease.Expires.Equal(e.clock.Now().Add(time.Minute)) {
		t.Fatalf("claimed %+v", p)
	}
	if !p.Lease.Held(e.clock.Now()) {
		t.Fatal("lease not held")
	}
	// The same owner retrying gets its lease back; another owner is refused.
	again, err := e.jobs.Claim(ctx, j.ID, "start", "w1", time.Minute)
	wantErr(t, err, tide.ErrDuplicate)
	if again.Lease != p.Lease {
		t.Fatalf("retried claim %+v", again.Lease)
	}
	if _, err := e.jobs.Claim(ctx, j.ID, "start", "w2", time.Minute); !errors.Is(err, tide.ErrLeased) {
		t.Fatalf("claim by another owner: %v", err)
	}
	e.clock.Advance(50 * time.Second)
	p, err = e.jobs.Heartbeat(ctx, j.ID, p.Lease, time.Minute)
	if err != nil || !p.Lease.Expires.Equal(e.clock.Now().Add(time.Minute)) {
		t.Fatalf("heartbeat %+v, %v", p.Lease, err)
	}
	if _, err := e.jobs.Heartbeat(ctx, j.ID, p.Lease, 0); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("heartbeat without ttl: %v", err)
	}
	e.clock.Advance(50 * time.Second)
	if n := e.sweep(); n != 0 {
		t.Fatalf("swept %d with a renewed lease", n)
	}
	p, err = e.jobs.Report(ctx, j.ID, p.Lease, tide.Report{Progress: map[string]int{"done": 3}, ExternalID: "ext-1", Checkpoint: "submitted"})
	if err != nil || string(p.Progress) != `{"done":3}` || p.ExternalID != "ext-1" || p.Checkpoint != "submitted" {
		t.Fatalf("report %+v, %v", p, err)
	}
	if _, err := e.jobs.Report(ctx, j.ID, tide.Lease{}, tide.Report{Checkpoint: "x"}); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("report without the lease: %v", err)
	}
	if _, err := e.jobs.Fire(ctx, j.ID, "succeed", tide.Change[Job]{Lease: tide.Lease{Owner: "w2", Generation: p.Lease.Generation}}); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("result from another owner: %v", err)
	}
	done, err := e.jobs.Fire(ctx, j.ID, "succeed", tide.Change[Job]{Lease: p.Lease, Result: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, done, "succeeded")
	if done.Lease.Owner != "" || done.Lease.Generation != 1 || string(done.Result) != `"ok"` {
		t.Fatalf("succeeded %+v", done)
	}
	// The same result again is a duplicate; a heartbeat is stale.
	if _, err := e.jobs.Fire(ctx, j.ID, "succeed", tide.Change[Job]{Lease: p.Lease, Result: "again"}); !errors.Is(err, tide.ErrDuplicate) {
		t.Fatalf("duplicate result: %v", err)
	}
	if _, err := e.jobs.Heartbeat(ctx, j.ID, p.Lease, time.Minute); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("heartbeat after the end: %v", err)
	}
	if _, err := e.jobs.Report(ctx, j.ID, p.Lease, tide.Report{}); !errors.Is(err, tide.ErrFinished) {
		t.Fatalf("report after the end: %v", err)
	}
	if _, err := e.jobs.Claim(ctx, j.ID, "start", "w3", time.Minute); !errors.Is(err, tide.ErrFinished) {
		t.Fatalf("claim after the end: %v", err)
	}
	// Report on a process nobody holds needs no lease.
	q := e.startJob("")
	if _, err := e.jobs.Report(ctx, q.ID, tide.Lease{}, tide.Report{Checkpoint: "queued"}); err != nil {
		t.Fatal(err)
	}
}

func testStaleLease(t *testing.T, e *env) {
	ctx := t.Context()
	j := e.startJob("")
	first, err := e.jobs.Claim(ctx, j.ID, "start", "w1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(2 * time.Minute)
	if n := e.sweep(); n != 1 { // retry: back to queued
		t.Fatalf("swept %d", n)
	}
	second, err := e.jobs.Claim(ctx, j.ID, "start", "w2", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if second.Lease.Generation != 2 || second.Attempts != 2 {
		t.Fatalf("second claim %+v", second)
	}
	// The first executor wakes up late: everything it sends is refused.
	if _, err := e.jobs.Fire(ctx, j.ID, "fail", tide.Change[Job]{Lease: first.Lease, Result: "late"}); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("stale result: %v", err)
	}
	if _, err := e.jobs.Heartbeat(ctx, j.ID, first.Lease, time.Minute); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("stale heartbeat: %v", err)
	}
	if _, err := e.jobs.Report(ctx, j.ID, first.Lease, tide.Report{Progress: 1}); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("stale report: %v", err)
	}
	p, err := e.jobs.Fire(ctx, j.ID, "succeed", tide.Change[Job]{Lease: second.Lease, Result: "fresh"})
	if err != nil {
		t.Fatal(err)
	}
	// After the end the stale result is still refused, and the result stays.
	if _, err := e.jobs.Fire(ctx, j.ID, "fail", tide.Change[Job]{Lease: first.Lease}); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("stale result after the end: %v", err)
	}
	got, _ := e.jobs.Get(ctx, j.ID)
	if got.State != "succeeded" || string(got.Result) != `"fresh"` || got.Version != p.Version {
		t.Fatalf("final %+v", got)
	}
}

func testReconcile(t *testing.T, e *env) {
	ctx := t.Context()
	j := e.startJob("")
	for attempt := 1; attempt <= 2; attempt++ {
		p, err := e.jobs.Claim(ctx, j.ID, "start", "w1", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if p.Attempts != attempt {
			t.Fatalf("attempt %d, want %d", p.Attempts, attempt)
		}
		// The executor records the external request before making it,
		// then crashes after the external system completed it.
		if _, err := e.jobs.Report(ctx, j.ID, p.Lease, tide.Report{ExternalID: fmt.Sprint("ext-", attempt), Checkpoint: "submitted"}); err != nil {
			t.Fatal(err)
		}
		e.clock.Advance(time.Minute)
		if n := e.sweep(); n != 1 {
			t.Fatalf("swept %d", n)
		}
	}
	p, err := e.jobs.Get(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, p, "unknown")
	if p.Event != "lost" || p.ExternalID != "ext-2" || p.Checkpoint != "submitted" || p.Lease.Owner != "" || p.Finished() {
		t.Fatalf("unknown %+v", p)
	}
	// Nothing executes it again.
	if _, err := e.jobs.ClaimNext(ctx, "start", "w9", time.Minute); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("ClaimNext found a process to reconcile: %v", err)
	}
	if _, err := e.jobs.Claim(ctx, j.ID, "start", "w9", time.Minute); !errors.Is(err, tide.ErrTransition) {
		t.Fatalf("claim of a process to reconcile: %v", err)
	}
	e.clock.Advance(time.Hour)
	if n := e.sweep(); n != 0 {
		t.Fatalf("swept %d in reconcile", n)
	}
	page, err := e.jobs.List(ctx, tide.Query{States: []tide.State{"unknown"}})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("list unknown %+v, %v", page, err)
	}
	// The application looks the external request up and resolves it.
	p, err = e.jobs.Fire(ctx, j.ID, "confirm", tide.Change[Job]{Result: map[string]string{"external": p.ExternalID}})
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, p, "succeeded")
	// Or routes it to manual review.
	k := e.startJob("")
	kp, err := e.jobs.Claim(ctx, k.ID, "start", "w1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Minute)
	e.sweep()
	if _, err := e.jobs.Claim(ctx, k.ID, "start", "w1", time.Minute); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Minute)
	e.sweep()
	r, err := e.jobs.Fire(ctx, k.ID, "escalate", tide.Change[Job]{Reason: "needs a human"})
	if err != nil || r.State != "review" || r.Reason != "needs a human" || r.Lease.Generation != kp.Lease.Generation+1 {
		t.Fatalf("escalate %+v, %v", r, err)
	}
}

func testCancel(t *testing.T, e *env) {
	ctx := t.Context()
	j := e.startJob("")
	p, err := e.jobs.Claim(ctx, j.ID, "start", "w1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c, err := e.jobs.Cancel(ctx, j.ID, tide.Change[Job]{Reason: "user canceled"})
	if err != nil {
		t.Fatal(err)
	}
	if c.State != "canceled" || c.Event != tide.CancelEvent || c.Reason != "user canceled" || c.Lease.Owner != "" || !c.Finished() {
		t.Fatalf("canceled %+v", c)
	}
	// The executor's late result does not reopen it.
	late, err := e.jobs.Fire(ctx, j.ID, "succeed", tide.Change[Job]{Lease: p.Lease, Result: "done"})
	wantErr(t, err, tide.ErrFinished)
	if late.State != "canceled" || late.Result != nil {
		t.Fatalf("after late result %+v", late)
	}
	if _, err := e.jobs.Heartbeat(ctx, j.ID, p.Lease, time.Minute); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("heartbeat after cancel: %v", err)
	}
	if _, err := e.jobs.Cancel(ctx, j.ID, tide.Change[Job]{}); !errors.Is(err, tide.ErrDuplicate) {
		t.Fatalf("second cancel: %v", err)
	}
	e.clock.Advance(time.Hour)
	if n := e.sweep(); n != 0 {
		t.Fatalf("swept %d canceled", n)
	}
	a := e.startApproval("")
	if _, err := e.approvals.Fire(ctx, a.ID, "approve", tide.Change[Approval]{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.approvals.Cancel(ctx, a.ID, tide.Change[Approval]{}); !errors.Is(err, tide.ErrFinished) {
		t.Fatalf("cancel after approve: %v", err)
	}
}

func testClaimNext(t *testing.T, e *env) {
	ctx := t.Context()
	if _, err := e.jobs.ClaimNext(ctx, "start", "w1", time.Minute); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("empty: %v", err)
	}
	if _, err := e.jobs.ClaimNext(ctx, "nope", "w1", time.Minute); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("unknown event: %v", err)
	}
	a := e.startJob("a")
	e.clock.Advance(time.Millisecond)
	b := e.startJob("b")
	p, err := e.jobs.ClaimNext(ctx, "start", "w1", time.Minute)
	if err != nil || p.ID != a.ID {
		t.Fatalf("first claim %v, %v; want %s", p.ID, err, a.ID)
	}
	p, err = e.jobs.ClaimNext(ctx, "start", "w2", time.Minute)
	if err != nil || p.ID != b.ID {
		t.Fatalf("second claim %v, %v; want %s", p.ID, err, b.ID)
	}
	if _, err := e.jobs.ClaimNext(ctx, "start", "w3", time.Minute); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("all claimed: %v", err)
	}
}

func testConcurrentClaimNext(t *testing.T, e *env) {
	ctx := t.Context()
	const n = 6
	for range n {
		e.startJob("")
	}
	var mu sync.Mutex
	seen := map[string]bool{}
	var wg sync.WaitGroup
	for i := range n + 2 {
		wg.Go(func() {
			p, err := e.jobs.ClaimNext(ctx, "start", fmt.Sprint("w", i), time.Minute)
			if errors.Is(err, tide.ErrNoWork) {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if seen[p.ID] {
				t.Errorf("%s claimed twice", p.ID)
			}
			seen[p.ID] = true
		})
	}
	wg.Wait()
	// Claims that lost a race may come back empty; the rest are still there.
	for {
		p, err := e.jobs.ClaimNext(ctx, "start", "late", time.Minute)
		if errors.Is(err, tide.ErrNoWork) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		seen[p.ID] = true
	}
	if len(seen) != n {
		t.Fatalf("claimed %d of %d", len(seen), n)
	}
}

func testList(t *testing.T, e *env) {
	ctx := t.Context()
	var ids []string
	for i := range 7 {
		p, err := e.approvals.Start(ctx, tide.Start[Approval]{Subject: []string{"alice", "bob"}[i%2]})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, p.ID)
		e.clock.Advance(time.Millisecond)
	}
	e.startJob("")
	if _, err := e.approvals.Fire(ctx, ids[2], "approve", tide.Change[Approval]{}); err != nil {
		t.Fatal(err)
	}
	var got []string
	q := tide.Query{States: []tide.State{"pending"}, Limit: 2}
	for {
		page, err := e.approvals.List(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range page.Items {
			got = append(got, p.ID)
		}
		if page.Next == "" {
			break
		}
		q.After = page.Next
	}
	want := slices.Delete(slices.Clone(ids), 2, 3)
	if !slices.Equal(got, want) {
		t.Fatalf("pending pages %v, want %v", got, want)
	}
	page, err := e.approvals.List(ctx, tide.Query{Subject: "alice"})
	if err != nil || len(page.Items) != 4 || page.Next != "" {
		t.Fatalf("alice's %d, next %q, %v", len(page.Items), page.Next, err)
	}
	page, err = e.approvals.List(ctx, tide.Query{Subject: "alice", States: []tide.State{"pending"}})
	if err != nil || len(page.Items) != 3 {
		t.Fatalf("alice's pending %d, %v", len(page.Items), err)
	}
	all, err := e.approvals.List(ctx, tide.Query{})
	if err != nil || len(all.Items) != 7 {
		t.Fatalf("all %d, %v", len(all.Items), err)
	}
	for _, bad := range []tide.Query{{Limit: -1}, {Limit: 1001}, {After: "!!"}} {
		if _, err := e.approvals.List(ctx, bad); !errors.Is(err, tide.ErrInvalid) {
			t.Fatalf("List(%+v): %v", bad, err)
		}
	}
}

func testHooks(t *testing.T, e *env) {
	ctx := t.Context()
	engine, err := tide.New(e.store, tide.Config{Now: e.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	var entered []tide.State
	var mu sync.Mutex
	fail := false
	spec := ApprovalSpec()
	spec.Kind = "hooked"
	spec.OnEntry = func(ctx context.Context, en tide.Entry[Approval]) ([]dove.Message, error) {
		p := en.Process
		mu.Lock()
		defer mu.Unlock()
		if fail {
			return nil, errors.New("hook failed")
		}
		entered = append(entered, p.State)
		if p.State == "approved" {
			return []dove.Message{{Topic: "dispatch", Key: p.ID}}, nil
		}
		return nil, nil
	}
	kind := tide.MustRegister(engine, spec)
	p, err := kind.Start(ctx, tide.Start[Approval]{Messages: []dove.Message{{Topic: "created"}}})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	fail = true
	mu.Unlock()
	if _, err := kind.Fire(ctx, p.ID, "approve", tide.Change[Approval]{}); err == nil {
		t.Fatal("hook error did not abort")
	}
	got, _ := kind.Get(ctx, p.ID)
	wantState(t, got, "pending")
	mu.Lock()
	fail = false
	mu.Unlock()
	if _, err := kind.Fire(ctx, p.ID, "approve", tide.Change[Approval]{Messages: []dove.Message{{Topic: "audit"}}}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(entered, []tide.State{"pending", "approved"}) {
		t.Fatalf("entered %v", entered)
	}
	if e.h.Staged != nil {
		var topics []string
		for _, m := range e.h.Staged(t, e.store) {
			topics = append(topics, m.Topic)
		}
		if !slices.Equal(topics, []string{"created", "audit", "dispatch"}) {
			t.Fatalf("staged %v", topics)
		}
	}
	if e.observed.Load() != 0 {
		t.Fatalf("the suite engine observed %d transitions of another engine", e.observed.Load())
	}
}

func testRestart(t *testing.T, e *env) {
	ctx := t.Context()
	p := e.startApproval("waiting")
	j := e.startJob("")
	if _, err := e.jobs.Claim(ctx, j.ID, "start", "w1", time.Minute); err != nil {
		t.Fatal(err)
	}
	if e.observed.Load() != 3 {
		t.Fatalf("observed %d transitions", e.observed.Load())
	}
	// The program stops; a new one opens the same data and registers the
	// same kinds.
	s := e.store
	if e.h.Reopen != nil {
		s = e.h.Reopen(t, e.store)
	}
	e.open(s)
	got, err := e.approvals.ByKey(ctx, "waiting")
	if err != nil || got.ID != p.ID || got.State != "pending" {
		t.Fatalf("after restart %+v, %v", got, err)
	}
	e.clock.Advance(2 * time.Hour)
	if n := e.sweep(); n != 2 {
		t.Fatalf("restarted engine swept %d of 2", n)
	}
	got, _ = e.approvals.Get(ctx, p.ID)
	wantState(t, got, "expired")
	job, _ := e.jobs.Get(ctx, j.ID)
	wantState(t, job, "queued")
	// An engine without kinds sweeps nothing.
	empty, err := tide.New(s, tide.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := empty.Sweep(ctx); n != 0 || err != nil {
		t.Fatalf("empty engine swept %d, %v", n, err)
	}
}

func (e *env) startCommand(in tide.Start[Command]) tide.Process[Command] {
	e.t.Helper()
	p, err := e.commands.Start(e.t.Context(), in)
	if err != nil {
		e.t.Fatal(err)
	}
	e.clock.Advance(time.Millisecond)
	return p
}

// deliverTo is the claim of an executor with capabilities caps at version.
func deliverTo(owner string, caps []string, version int) tide.Claim[Command] {
	return tide.Claim[Command]{
		Event: "deliver", Owner: owner, TTL: time.Minute,
		Change: tide.Change[Command]{Update: func(c *Command) error { c.Holder = owner; return nil }},
		Filter: tide.Filter[Command]{
			Subjects: []string{owner, "*"},
			Within:   caps,
			Match:    func(p tide.Process[Command]) bool { return p.Data.MinVersion <= version },
		},
	}
}

func testClaimFilter(t *testing.T, e *env) {
	ctx := t.Context()
	a := e.startCommand(tide.Start[Command]{Subject: "w1", Labels: []string{"shell"}})
	b := e.startCommand(tide.Start[Command]{Subject: "*", Labels: []string{"browser"}})
	c := e.startCommand(tide.Start[Command]{Subject: "*"})
	d := e.startCommand(tide.Start[Command]{Subject: "*", Labels: []string{"shell", "gpu", "shell"}, Data: Command{MinVersion: 2}})
	other := e.startCommand(tide.Start[Command]{Subject: "w2"})
	if !slices.Equal(d.Labels, []string{"gpu", "shell"}) {
		t.Fatalf("labels %v", d.Labels)
	}
	if _, err := e.commands.Start(ctx, tide.Start[Command]{Labels: []string{""}}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("empty label: %v", err)
	}
	// w1 runs shell commands: its own, then the shared unlabeled one.
	p, err := e.commands.ClaimNextWith(ctx, deliverTo("w1", []string{"shell"}, 1))
	if err != nil || p.ID != a.ID || p.Data.Holder != "w1" || p.State != "delivered" || p.Attempts != 0 || p.Lease.Generation != 1 {
		t.Fatalf("first %+v, %v", p, err)
	}
	p, err = e.commands.ClaimNextWith(ctx, deliverTo("w1", []string{"shell"}, 1))
	if err != nil || p.ID != c.ID {
		t.Fatalf("second %s, %v; want %s", p.ID, err, c.ID)
	}
	if _, err := e.commands.ClaimNextWith(ctx, deliverTo("w1", []string{"shell"}, 1)); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("nothing left for w1: %v", err)
	}
	// The GPU command needs version 2: Match turns down version 1.
	gpu := deliverTo("w3", []string{"gpu", "shell"}, 1)
	gpu.Filter.Has = []string{"gpu"}
	if _, err := e.commands.ClaimNextWith(ctx, gpu); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("old version: %v", err)
	}
	gpu = deliverTo("w3", []string{"gpu", "shell", "browser"}, 2)
	gpu.Filter.Has = []string{"gpu"}
	if p, err = e.commands.ClaimNextWith(ctx, gpu); err != nil || p.ID != d.ID {
		t.Fatalf("gpu %s, %v; want %s", p.ID, err, d.ID)
	}
	// An empty Within admits unlabeled processes only.
	if p, err = e.commands.ClaimNextWith(ctx, deliverTo("w2", []string{}, 1)); err != nil || p.ID != other.ID {
		t.Fatalf("unlabeled %s, %v; want %s", p.ID, err, other.ID)
	}
	// Scan bounds Match.
	z := e.startCommand(tide.Start[Command]{Subject: "*"})
	pick := deliverTo("w4", nil, 1)
	pick.Filter.Match = func(p tide.Process[Command]) bool { return p.ID != b.ID }
	pick.Filter.Scan = 1
	_, err = e.commands.ClaimNextWith(ctx, pick)
	se, ok := errors.AsType[*tide.ScanError](err)
	if !errors.Is(err, tide.ErrNoWork) || !ok || se.After != b.ID {
		t.Fatalf("scan of one: %v", err)
	}
	// ScanError.After continues past the rejected candidates.
	pick.Filter.After = se.After
	if p, err = e.commands.ClaimNextWith(ctx, pick); err != nil || p.ID != z.ID {
		t.Fatalf("after a mismatch %s, %v; want %s", p.ID, err, z.ID)
	}
	_, err = e.commands.ClaimNextWith(ctx, pick)
	if _, ok := errors.AsType[*tide.ScanError](err); !errors.Is(err, tide.ErrNoWork) || ok {
		t.Fatalf("end of the queue: %v", err)
	}
	for _, bad := range []tide.Filter[Command]{{Scan: -1}, {Within: []string{""}}, {Has: []string{""}}} {
		cl := deliverTo("w9", nil, 1)
		cl.Filter = bad
		if _, err := e.commands.ClaimNextWith(ctx, cl); !errors.Is(err, tide.ErrInvalid) {
			t.Fatalf("filter %+v: %v", bad, err)
		}
	}
	// A process past its deadline can be left to the sweeper.
	late := e.startCommand(tide.Start[Command]{Subject: "*", Data: Command{StartBy: e.clock.Now().Add(time.Second)}})
	if !late.Deadline.Equal(late.Data.StartBy) {
		t.Fatalf("start deadline %v, want %v", late.Deadline, late.Data.StartBy)
	}
	e.clock.Advance(time.Second)
	skip := deliverTo("w5", []string{}, 1)
	skip.Filter.SkipOverdue = true
	skip.Filter.Match = nil
	if _, err := e.commands.ClaimNextWith(ctx, skip); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("overdue claimed: %v", err)
	}
	if n := e.sweep(); n != 1 {
		t.Fatalf("swept %d", n)
	}
	// Labels change with a transition.
	q, err := e.commands.Cancel(ctx, d.ID, tide.Change[Command]{Labels: []string{"z", "a"}})
	if err != nil || !slices.Equal(q.Labels, []string{"a", "z"}) {
		t.Fatalf("relabeled %v, %v", q.Labels, err)
	}
	if _, err := e.commands.Cancel(ctx, c.ID, tide.Change[Command]{Labels: []string{""}}); !errors.Is(err, tide.ErrInvalid) {
		t.Fatalf("empty label in a change: %v", err)
	}
}

// testClaimSubjects checks that a claim for several subjects takes the
// oldest process of any of them, with and without Match.
func testClaimSubjects(t *testing.T, e *env) {
	ctx := t.Context()
	subjects := []string{"w1", "*", "w1", ""} // repeated and empty ones too
	for i := range 150 {
		subjects = append(subjects, fmt.Sprint("pool-", i))
	}
	for _, match := range []func(tide.Process[Command]) bool{nil, func(tide.Process[Command]) bool { return true }} {
		var want []string
		for _, subject := range []string{"*", "w2", "w1", "pool-149", "", "w2", "*", "pool-0", "w1"} {
			if p := e.startCommand(tide.Start[Command]{Subject: subject}); subject != "w2" {
				want = append(want, p.ID)
			}
		}
		claim := deliverTo("w1", nil, 1)
		claim.Filter.Subjects, claim.Filter.Match = subjects, match
		var got []string
		for {
			p, err := e.commands.ClaimNextWith(ctx, claim)
			if errors.Is(err, tide.ErrNoWork) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, p.ID)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("claimed %v, want %v", got, want)
		}
	}
}

func testLeaseContinues(t *testing.T, e *env) {
	ctx := t.Context()
	x := e.startCommand(tide.Start[Command]{Subject: "*"})
	claim := func(event, owner string, c tide.Change[Command]) (tide.Process[Command], error) {
		return e.commands.ClaimWith(ctx, x.ID, tide.Claim[Command]{Event: event, Owner: owner, TTL: 30 * time.Second, Change: c})
	}
	d, err := claim("deliver", "w1", tide.Change[Command]{Update: func(c *Command) error { c.Holder = "w1"; return nil }})
	if err != nil || d.State != "delivered" || d.Attempts != 0 || d.Lease.Generation != 1 || d.Data.Holder != "w1" {
		t.Fatalf("delivered %+v, %v", d, err)
	}
	// A retried delivery renews the lease and changes nothing else.
	e.clock.Advance(10 * time.Second)
	again, err := claim("deliver", "w1", tide.Change[Command]{Update: func(c *Command) error { c.Holder = "nobody"; return nil }})
	wantErr(t, err, tide.ErrDuplicate)
	if again.Lease.Generation != 1 || !again.Lease.Expires.Equal(e.clock.Now().Add(30*time.Second)) || again.Data.Holder != "w1" {
		t.Fatalf("renewed %+v", again)
	}
	if _, err := claim("deliver", "w2", tide.Change[Command]{}); !errors.Is(err, tide.ErrLeased) {
		t.Fatalf("delivery to another owner: %v", err)
	}
	if _, err := claim("ack", "w2", tide.Change[Command]{}); !errors.Is(err, tide.ErrLeased) {
		t.Fatalf("ack by another owner: %v", err)
	}
	if _, err := claim("ack", "w1", tide.Change[Command]{Lease: tide.Lease{Owner: "w1", Generation: 7}}); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("ack under another lease: %v", err)
	}
	if _, err := claim("ack", "w1", tide.Change[Command]{Version: 1}); !errors.Is(err, tide.ErrConflict) {
		t.Fatalf("ack at an old version: %v", err)
	}
	page, err := e.commands.List(ctx, tide.Query{LeaseOwner: "w1"})
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != x.ID {
		t.Fatalf("w1 holds %+v, %v", page.Items, err)
	}
	q := tide.Query{LeaseOwner: "w1"}
	page, err = e.commands.List(ctx, q.WithLeaseExpiresBy(again.Lease.Expires.Add(-time.Microsecond)))
	if err != nil || len(page.Items) != 0 {
		t.Fatalf("lease not yet due: %+v, %v", page.Items, err)
	}
	page, err = e.commands.List(ctx, q.WithLeaseExpiresBy(again.Lease.Expires))
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != x.ID {
		t.Fatalf("lease due: %+v, %v", page.Items, err)
	}
	// The acknowledgement continues the lease as an attempt.
	r, err := claim("ack", "w1", tide.Change[Command]{Lease: again.Lease, Progress: "started"})
	if err != nil || r.State != "running" || r.Attempts != 1 || r.Lease.Generation != 1 || string(r.Progress) != `"started"` {
		t.Fatalf("acked %+v, %v", r, err)
	}
	// The work moves to w1's next session.
	if _, err := e.commands.Transfer(ctx, x.ID, d.Lease, "w1#2", time.Minute); err != nil {
		t.Fatal(err) // an older Expires does not matter, owner and generation do
	}
	cur, _ := e.commands.Get(ctx, x.ID)
	if cur.Lease.Owner != "w1#2" || cur.Lease.Generation != 2 || cur.State != "running" || cur.Attempts != 1 {
		t.Fatalf("transferred %+v", cur)
	}
	if _, err := e.commands.Transfer(ctx, x.ID, r.Lease, "w3", time.Minute); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("transfer of a stale lease: %v", err)
	}
	for _, bad := range []struct {
		to  string
		ttl time.Duration
	}{{"", time.Minute}, {"w3", 0}} {
		if _, err := e.commands.Transfer(ctx, x.ID, cur.Lease, bad.to, bad.ttl); !errors.Is(err, tide.ErrInvalid) {
			t.Fatalf("transfer to %q for %v: %v", bad.to, bad.ttl, err)
		}
	}
	if _, err := e.commands.Heartbeat(ctx, x.ID, r.Lease, time.Minute); !errors.Is(err, tide.ErrStaleLease) {
		t.Fatalf("heartbeat of the old owner: %v", err)
	}
	if page, _ := e.commands.List(ctx, tide.Query{LeaseOwner: "w1"}); len(page.Items) != 0 {
		t.Fatalf("w1 still holds %d", len(page.Items))
	}
	// A Leased event enters another leased state with the lease.
	p, err := e.commands.Fire(ctx, x.ID, "pause", tide.Change[Command]{Lease: cur.Lease})
	if err != nil || p.State != "delivered" || p.Lease != cur.Lease {
		t.Fatalf("paused %+v, %v", p, err)
	}
	p, err = e.commands.ClaimWith(ctx, x.ID, tide.Claim[Command]{Event: "ack", Owner: "w1#2", TTL: time.Minute})
	if err != nil || p.Attempts != 2 || p.Lease.Generation != 2 {
		t.Fatalf("resumed %+v, %v", p, err)
	}
	done, err := e.commands.Fire(ctx, x.ID, "finish", tide.Change[Command]{Lease: p.Lease})
	if err != nil || done.State != "done" {
		t.Fatalf("finished %+v, %v", done, err)
	}
	if _, err := e.commands.Transfer(ctx, x.ID, p.Lease, "w3", time.Minute); !errors.Is(err, tide.ErrFinished) {
		t.Fatalf("transfer after the end: %v", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	want := []entered{
		{"", "queued", "", tide.Signal},
		{"queued", "delivered", "", tide.Signal},
		{"delivered", "running", "w1", tide.Signal},
		{"running", "delivered", "w1#2", tide.Signal},
		{"delivered", "running", "w1#2", tide.Signal},
		{"running", "done", "w1#2", tide.Signal},
	}
	if !slices.Equal(e.entries, want) {
		t.Fatalf("entries %+v, want %+v", e.entries, want)
	}
}

func testOwnDeadline(t *testing.T, e *env) {
	ctx := t.Context()
	startBy := e.clock.Now().Add(10 * time.Minute)
	x := e.startCommand(tide.Start[Command]{Data: Command{StartBy: startBy}})
	if !x.Deadline.Equal(startBy) {
		t.Fatalf("deadline %v, want %v", x.Deadline, startBy)
	}
	// An unacknowledged delivery lapses and returns with its deadline.
	if _, err := e.commands.ClaimNext(ctx, "deliver", "w1", time.Minute); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Minute)
	if n := e.sweep(); n != 1 {
		t.Fatalf("swept %d", n)
	}
	p, _ := e.commands.Get(ctx, x.ID)
	if p.State != "queued" || p.Attempts != 0 || !p.Deadline.Equal(startBy) {
		t.Fatalf("redelivered %+v", p)
	}
	// So does a lost execution.
	d, err := e.commands.ClaimNext(ctx, "deliver", "w2", time.Minute)
	if err != nil || d.Lease.Generation != 2 {
		t.Fatalf("second delivery %+v, %v", d, err)
	}
	if _, err := e.commands.Claim(ctx, x.ID, "ack", "w2", time.Minute); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(time.Minute)
	if n := e.sweep(); n != 1 {
		t.Fatalf("swept %d", n)
	}
	p, _ = e.commands.Get(ctx, x.ID)
	if p.State != "queued" || p.Event != "retry" || p.Attempts != 1 || !p.Deadline.Equal(startBy) {
		t.Fatalf("retried %+v", p)
	}
	e.clock.Advance(10 * time.Minute)
	if n := e.sweep(); n != 1 {
		t.Fatalf("swept %d", n)
	}
	p, _ = e.commands.Get(ctx, x.ID)
	wantState(t, p, "expired")
	e.mu.Lock()
	defer e.mu.Unlock()
	if got := e.entries[2]; got != (entered{"delivered", "queued", "w1", tide.LeaseExpiry}) {
		t.Fatalf("redelivery entry %+v", got)
	}
}

func testConcurrentFilteredClaims(t *testing.T, e *env) {
	ctx := t.Context()
	const n = 8
	for i := range n {
		e.startCommand(tide.Start[Command]{Subject: "*", Labels: []string{"shell"}, Data: Command{MinVersion: i % 2}})
	}
	var mu sync.Mutex
	seen := map[string]bool{}
	claim := func(owner string) error {
		p, err := e.commands.ClaimNextWith(ctx, deliverTo(owner, []string{"shell"}, 1))
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		if seen[p.ID] {
			t.Errorf("%s claimed twice", p.ID)
		}
		seen[p.ID] = true
		return nil
	}
	var wg sync.WaitGroup
	for i := range n + 2 {
		wg.Go(func() {
			if err := claim(fmt.Sprint("w", i)); err != nil && !errors.Is(err, tide.ErrNoWork) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for {
		err := claim("late")
		if errors.Is(err, tide.ErrNoWork) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != n {
		t.Fatalf("claimed %d of %d", len(seen), n)
	}
}
