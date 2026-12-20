package tide

import (
	"context"
	"log/slog"
	"time"

	"github.com/luminyra/tick"
)

// Sweep fires the Deadline events of processes whose deadline has passed
// and the LeaseExpiry events of processes whose lease has expired, for
// every kind registered with e, and returns how many it fired. It reads due
// processes in ID order, in batches of Config.SweepBatch, until it has passed
// the last one, so processes that keep failing never hide the ones behind
// them.
//
// Each process changes in its own transaction, which first checks that the
// event is still due, so a signal that wins the race against the deadline
// stands, and sweepers on several replicas never fire an event twice. Call
// Sweep periodically, for example with [Engine.SweepJob]; a process waits
// at most one period past its deadline. State lives in the database, so a
// restarted program, or another replica, sweeps what a stopped one left.
//
// A process that fails to change is logged and skipped; Sweep returns the
// first such error with the count.
func (e *Engine) Sweep(ctx context.Context) (int, error) {
	targets, kinds := e.targets()
	if len(targets) == 0 {
		return 0, nil
	}
	total := 0
	var first error
	after := ""
	for {
		refs, err := e.store.due(ctx, e.now(), targets, after, e.batch)
		if err != nil {
			if first == nil {
				first = err
			}
			return total, first
		}
		fired := 0
		for _, r := range refs {
			after = r.id
			ok, err := kinds[r.kind].sweepOne(ctx, r.id)
			if err != nil {
				e.logger.ErrorContext(ctx, "tide: sweep failed", slog.String("kind", r.kind),
					slog.String("id", r.id), slog.Any("error", err))
				if first == nil {
					first = err
				}
				continue
			}
			if ok {
				fired++
			}
		}
		total += fired
		if len(refs) < e.batch || ctx.Err() != nil {
			return total, first
		}
	}
}

func (e *Engine) targets() ([]target, map[string]kindHandle) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var targets []target
	kinds := make(map[string]kindHandle, len(e.kinds))
	for name, k := range e.kinds {
		s := k.compiled()
		t := target{kind: name, deadline: s.deadlineStates(), expiry: s.expiryStates()}
		if len(t.deadline) == 0 && len(t.expiry) == 0 {
			continue
		}
		targets = append(targets, t)
		kinds[name] = k
	}
	return targets, kinds
}

// SweepJob returns a tick job named "tide-sweep" that calls Sweep every
// interval, skipping a run while the previous one is still busy and giving
// each run the interval as its timeout. Sweeping on several replicas at
// once is safe; to sweep on one replica per interval, set the scheduler's
// Claimer, such as the Claimer of a github.com/luminyra/dove/outbox
// outbox in the same database.
func (e *Engine) SweepJob(interval time.Duration) tick.Job {
	return tick.Job{
		Name:     "tide-sweep",
		Schedule: tick.Every(interval),
		Overlap:  tick.Skip,
		Timeout:  interval,
		Run: func(ctx context.Context) error {
			_, err := e.Sweep(ctx)
			return err
		},
	}
}
