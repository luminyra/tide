package tide_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/tide"
)

type Approval struct {
	Action   string `json:"action"`
	Approver string `json:"approver,omitempty"`
}

var approvalSpec = tide.Spec[Approval]{
	Kind:     "approval",
	States:   []tide.State{"pending", "approved", "rejected", "expired"},
	Initial:  "pending",
	Final:    []tide.State{"approved", "rejected", "expired"},
	Timeouts: map[tide.State]time.Duration{"pending": 24 * time.Hour},
	Events: []tide.Event{
		{Name: "approve", From: []tide.State{"pending"}, To: "approved"},
		{Name: "reject", From: []tide.State{"pending"}, To: "rejected"},
		{Name: "expire", From: []tide.State{"pending"}, To: "expired", On: tide.Deadline},
	},
}

// A human decision races a 24-hour timeout; the first transition wins and
// the loser is told what happened.
func Example_decision() {
	ctx := context.Background()
	engine, _ := tide.New(tide.NewMemoryStore(), tide.Config{})
	approvals := tide.MustRegister(engine, approvalSpec)

	p, _ := approvals.Start(ctx, tide.Start[Approval]{Key: "deploy-42", Subject: "alice", Data: Approval{Action: "deploy"}})
	_, err := approvals.Start(ctx, tide.Start[Approval]{Key: "deploy-42"})
	fmt.Println("start again:", errors.Is(err, tide.ErrDuplicate))

	p, _ = approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{
		Update:   func(a *Approval) error { a.Approver = "alice"; return nil },
		Messages: []dove.Message{{Topic: "deploy.dispatch", Key: p.ID}},
	})
	fmt.Println(p.State, p.Data.Approver)

	_, err = approvals.Fire(ctx, p.ID, "approve", tide.Change[Approval]{})
	fmt.Println("approve again:", errors.Is(err, tide.ErrDuplicate))
	late, err := approvals.Fire(ctx, p.ID, "reject", tide.Change[Approval]{})
	fmt.Println("reject later:", errors.Is(err, tide.ErrFinished), late.State)
	// Output:
	// start again: true
	// approved alice
	// approve again: true
	// reject later: true approved
}

// A deadline fires when the sweeper finds it due, on any engine that
// registered the kind, including one started after a restart.
func Example_timeout() {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := tide.NewMemoryStore()
	first, _ := tide.New(store, tide.Config{Now: clock})
	approvals := tide.MustRegister(first, approvalSpec)
	p, _ := approvals.Start(ctx, tide.Start[Approval]{Data: Approval{Action: "refund"}})
	fmt.Println("deadline:", p.Deadline.Format(time.RFC3339))

	// The program restarts a day later.
	now = now.Add(25 * time.Hour)
	second, _ := tide.New(store, tide.Config{Now: clock})
	approvals = tide.MustRegister(second, approvalSpec)
	n, _ := second.Sweep(ctx)
	p, _ = approvals.Get(ctx, p.ID)
	fmt.Println(n, p.State)
	// Output:
	// deadline: 2026-12-16T09:00:00Z
	// 1 expired
}

type Run struct {
	Command string `json:"command"`
}

// An executor claims a run, records the external request before making it,
// and reports the result under its lease. A lease that expires mid-request
// leaves the run waiting for reconciliation instead of running it again.
func Example_execution() {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	engine, _ := tide.New(tide.NewMemoryStore(), tide.Config{Now: func() time.Time { return now }})
	runs := tide.MustRegister(engine, tide.Spec[Run]{
		Kind:      "run",
		States:    []tide.State{"queued", "running", "succeeded", "failed", "unknown"},
		Initial:   "queued",
		Final:     []tide.State{"succeeded", "failed"},
		Reconcile: []tide.State{"unknown"},
		Events: []tide.Event{
			{Name: "start", From: []tide.State{"queued"}, To: "running", Claim: true},
			{Name: "succeed", From: []tide.State{"running"}, To: "succeeded", Leased: true},
			{Name: "fail", From: []tide.State{"running"}, To: "failed", Leased: true},
			{Name: "lost", From: []tide.State{"running"}, To: "unknown", On: tide.LeaseExpiry},
			{Name: "confirm", From: []tide.State{"unknown"}, To: "succeeded"},
			{Name: "deny", From: []tide.State{"unknown"}, To: "failed"},
		},
	})
	_, _ = runs.Start(ctx, tide.Start[Run]{Data: Run{Command: "charge"}})

	p, _ := runs.ClaimNext(ctx, "start", "worker-1", 30*time.Second)
	fmt.Println(p.State, p.Lease.Owner, p.Lease.Generation)
	_, _ = runs.Report(ctx, p.ID, p.Lease, tide.Report{ExternalID: "charge-981", Checkpoint: "submitted"})

	// The worker dies before it reports the result.
	now = now.Add(time.Minute)
	_, _ = engine.Sweep(ctx)
	p, _ = runs.Get(ctx, p.ID)
	fmt.Println(p.State, p.ExternalID)

	// The application asks the payment provider about charge-981.
	p, _ = runs.Fire(ctx, p.ID, "confirm", tide.Change[Run]{Result: map[string]string{"charge": "charge-981"}})
	fmt.Println(p.State, string(p.Result))
	// Output:
	// running worker-1 1
	// unknown charge-981
	// succeeded {"charge":"charge-981"}
}
