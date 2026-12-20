package tide

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/tick"
)

type item struct {
	Name string `json:"name"`
}

func validSpec() Spec[item] {
	return Spec[item]{
		Kind:      "task",
		States:    []State{"queued", "running", "done", "unknown", "canceled", "waiting"},
		Initial:   "queued",
		Final:     []State{"done", "canceled"},
		Reconcile: []State{"unknown"},
		Canceled:  "canceled",
		Events: []Event{
			{Name: "start", From: []State{"queued", "running"}, To: "running", Claim: true},
			{Name: "finish", From: []State{"running"}, To: "done", Leased: true},
			{Name: "retry", From: []State{"running"}, To: "queued", On: LeaseExpiry, MaxAttempts: 3},
			{Name: "lost", From: []State{"running"}, To: "unknown", On: LeaseExpiry},
			{Name: "wait", From: []State{"queued"}, To: "waiting"},
			{Name: "wake", From: []State{"waiting"}, To: "queued", On: Deadline},
			{Name: "resolve", From: []State{"unknown"}, To: "done"},
		},
		Timeouts: map[State]time.Duration{"waiting": time.Minute},
	}
}

func TestCompileRejects(t *testing.T) {
	if _, err := compile(validSpec()); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*Spec[item]){
		"no kind":              func(s *Spec[item]) { s.Kind = "" },
		"empty state":          func(s *Spec[item]) { s.States = append(s.States, "") },
		"duplicate state":      func(s *Spec[item]) { s.States = append(s.States, "queued") },
		"unknown initial":      func(s *Spec[item]) { s.Initial = "nope" },
		"unknown final":        func(s *Spec[item]) { s.Final = append(s.Final, "nope") },
		"final initial":        func(s *Spec[item]) { s.Final = append(s.Final, "queued") },
		"unknown reconcile":    func(s *Spec[item]) { s.Reconcile = []State{"nope"} },
		"final reconcile":      func(s *Spec[item]) { s.Reconcile = []State{"done"} },
		"canceled not final":   func(s *Spec[item]) { s.Canceled = "queued" },
		"unnamed event":        func(s *Spec[item]) { s.Events[0].Name = "" },
		"duplicate event":      func(s *Spec[item]) { s.Events[1].Name = "start" },
		"reserved cancel":      func(s *Spec[item]) { s.Events[4].Name = CancelEvent },
		"no from":              func(s *Spec[item]) { s.Events[4].From = nil },
		"unknown from":         func(s *Spec[item]) { s.Events[4].From = []State{"nope"} },
		"from final":           func(s *Spec[item]) { s.Events[6].From = []State{"done"} },
		"unknown to":           func(s *Spec[item]) { s.Events[4].To = "nope" },
		"unknown trigger":      func(s *Spec[item]) { s.Events[4].On = 9 },
		"deadline claims":      func(s *Spec[item]) { s.Events[5].Claim = true },
		"claim and leased":     func(s *Spec[item]) { s.Events[0].Leased = true },
		"attempts on signal":   func(s *Spec[item]) { s.Events[4].MaxAttempts = 1 },
		"negative attempts":    func(s *Spec[item]) { s.Events[2].MaxAttempts = -1 },
		"claim into final":     func(s *Spec[item]) { s.Events[0].To = "done" },
		"enter leased":         func(s *Spec[item]) { s.Events[4].To = "running" },
		"claim from reconcile": func(s *Spec[item]) { s.Events[0].From = []State{"unknown"} },
		"leased from unleased": func(s *Spec[item]) { s.Events[1].From = []State{"queued"} },
		"expiry from unleased": func(s *Spec[item]) { s.Events[3].From = []State{"unknown"} },
		"initial leased": func(s *Spec[item]) {
			s.Events = []Event{{Name: "start", From: []State{"waiting"}, To: "queued", Claim: true}}
			s.Timeouts = nil
		},
		"two deadlines": func(s *Spec[item]) {
			s.Events = append(s.Events, Event{Name: "wake2", From: []State{"waiting"}, To: "queued", On: Deadline})
		},
		"guarded last expiry": func(s *Spec[item]) { s.Events[3].MaxAttempts = 5 },
		"timeout without deadline event": func(s *Spec[item]) {
			s.Timeouts = map[State]time.Duration{"queued": time.Minute}
		},
		"zero timeout":         func(s *Spec[item]) { s.Timeouts = map[State]time.Duration{"waiting": 0} },
		"no attempt on signal": func(s *Spec[item]) { s.Events[4].NoAttempt = true },
		"both hooks": func(s *Spec[item]) {
			s.OnEnter = func(context.Context, Process[item]) ([]dove.Message, error) { return nil, nil }
			s.OnEntry = func(context.Context, Entry[item]) ([]dove.Message, error) { return nil, nil }
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := validSpec()
			s.Events = append([]Event(nil), s.Events...)
			mutate(&s)
			if _, err := compile(s); !errors.Is(err, ErrInvalid) {
				t.Fatalf("compile: %v", err)
			}
		})
	}
}

func TestTriggerString(t *testing.T) {
	for trigger, want := range map[Trigger]string{Signal: "signal", Deadline: "deadline", LeaseExpiry: "lease-expiry", 7: "Trigger(7)"} {
		if got := trigger.String(); got != want {
			t.Errorf("%d: %q", trigger, got)
		}
	}
}

func TestEngineSetup(t *testing.T) {
	if _, err := New(nil, Config{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil store: %v", err)
	}
	if _, err := New(NewMemoryStore(), Config{SweepBatch: -1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("negative batch: %v", err)
	}
	e, err := New(NewMemoryStore(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	k := MustRegister(e, validSpec())
	if k.Name() != "task" {
		t.Fatalf("name %q", k.Name())
	}
	if _, err := Register(e, validSpec()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("registered twice: %v", err)
	}
	bad := validSpec()
	bad.Kind = ""
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("MustRegister did not panic")
			}
		}()
		MustRegister(e, bad)
	}()
	plain := validSpec()
	plain.Kind, plain.Canceled = "plain", ""
	p := MustRegister(e, plain)
	if _, err := p.Cancel(t.Context(), "x", Change[item]{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cancel without a canceled state: %v", err)
	}
}

func TestObserverAndLogging(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	e, err := New(NewMemoryStore(), Config{Logger: logger, Observe: func(context.Context, Transition) { panic("observer") }})
	if err != nil {
		t.Fatal(err)
	}
	k := MustRegister(e, validSpec())
	if _, err := k.Start(t.Context(), Start[item]{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "tide: transition") || !strings.Contains(out, "tide: observer panicked") {
		t.Fatalf("log %s", out)
	}
}

type bad struct{ Fail bool }

func (b bad) MarshalJSON() ([]byte, error) {
	if b.Fail {
		return nil, errors.New("cannot encode")
	}
	return []byte("{}"), nil
}

func TestEncodingErrors(t *testing.T) {
	ctx := t.Context()
	e, _ := New(NewMemoryStore(), Config{})
	s := Spec[bad]{Kind: "bad", States: []State{"a", "b"}, Initial: "a", Events: []Event{{Name: "go", From: []State{"a"}, To: "b"}}}
	k := MustRegister(e, s)
	if _, err := k.Start(ctx, Start[bad]{Data: bad{Fail: true}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("start: %v", err)
	}
	p, err := k.Start(ctx, Start[bad]{})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]Change[bad]{
		"result":   {Result: bad{Fail: true}},
		"progress": {Progress: bad{Fail: true}},
		"data":     {Update: func(b *bad) error { b.Fail = true; return nil }},
	} {
		if _, err := k.Fire(ctx, p.ID, "go", c); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestCorruptData(t *testing.T) {
	ctx := t.Context()
	m := NewMemoryStore()
	e, _ := New(m, Config{})
	k := MustRegister(e, validSpec())
	p, err := k.Start(ctx, Start[item]{})
	if err != nil {
		t.Fatal(err)
	}
	r := m.rows[p.ID]
	r.Data = []byte("{")
	m.rows[p.ID] = r
	if _, err := k.Get(ctx, p.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("get: %v", err)
	}
	if _, err := k.ByKey(ctx, p.Key); !errors.Is(err, ErrInvalid) {
		t.Fatalf("by key: %v", err)
	}
	if _, err := k.Fire(ctx, p.ID, "wait", Change[item]{Update: func(*item) error { return nil }}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("update: %v", err)
	}
	if _, err := k.Fire(ctx, p.ID, "wait", Change[item]{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("result: %v", err)
	}
}

func TestReclaimAfterExpiry(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	e, _ := New(NewMemoryStore(), Config{Now: func() time.Time { return now }})
	k := MustRegister(e, validSpec())
	p, _ := k.Start(ctx, Start[item]{})
	first, err := k.Claim(ctx, p.ID, "start", "w1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.Claim(ctx, p.ID, "start", "w1", time.Minute); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("retried claim: %v", err)
	}
	if _, err := k.Claim(ctx, p.ID, "start", "w2", time.Minute); !errors.Is(err, ErrLeased) {
		t.Fatalf("claim of a held lease: %v", err)
	}
	now = now.Add(time.Minute)
	// The claim event applies to running processes too, so an expired
	// lease can be taken over before the sweeper acts.
	second, err := k.ClaimNext(ctx, "start", "w2", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if second.Lease.Generation != first.Lease.Generation+1 || second.Attempts != 2 {
		t.Fatalf("reclaimed %+v", second)
	}
	if ok, err := k.sweepOne(ctx, p.ID); ok || err != nil {
		t.Fatalf("sweep of a live lease: %v, %v", ok, err)
	}
	if ok, err := k.sweepOne(ctx, "missing"); ok || err != nil {
		t.Fatalf("sweep of a missing process: %v, %v", ok, err)
	}
	if _, err := k.Fire(ctx, p.ID, "finish", Change[item]{Lease: first.Lease}); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale finish: %v", err)
	}
	// A deadline from a timeout, and a sweep of it.
	q, _ := k.Start(ctx, Start[item]{})
	q, err = k.Fire(ctx, q.ID, "wait", Change[item]{})
	if err != nil || !q.Deadline.Equal(now.Add(time.Minute)) {
		t.Fatalf("wait %+v, %v", q, err)
	}
	now = now.Add(time.Minute)
	if ok, err := k.sweepOne(ctx, q.ID); !ok || err != nil {
		t.Fatalf("sweep of a due deadline: %v, %v", ok, err)
	}
}

func TestMemoryTransactions(t *testing.T) {
	ctx := t.Context()
	m := NewMemoryStore()
	e, _ := New(m, Config{})
	s := validSpec()
	var seen int
	var k *Kind[item]
	s.OnEnter = func(ctx context.Context, p Process[item]) ([]dove.Message, error) {
		if p.Data.Name == "panic" {
			panic("hook")
		}
		// Reads in the hook see the transaction.
		got, err := k.Get(ctx, p.ID)
		if err != nil || got.State != p.State {
			return nil, errors.New("hook read")
		}
		page, err := k.List(ctx, Query{})
		if err != nil {
			return nil, err
		}
		seen = len(page.Items)
		return nil, nil
	}
	k = MustRegister(e, s)
	if _, err := k.Start(ctx, Start[item]{ID: "same", Key: "a"}); err != nil {
		t.Fatal(err)
	}
	if seen != 1 {
		t.Fatalf("hook saw %d", seen)
	}
	if _, err := k.Start(ctx, Start[item]{ID: "same", Key: "b"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate ID: %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = k.Start(ctx, Start[item]{Data: item{Name: "panic"}})
	}()
	// The panic released the store.
	if _, err := k.Get(ctx, "same"); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := k.Start(canceled, Start[item]{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context: %v", err)
	}
}

// failingStore fails the operations named by its errors.
type failingStore struct {
	*MemoryStore
	dueErr, txErr error
}

func (f failingStore) due(ctx context.Context, now time.Time, targets []target, after string, limit int) ([]ref, error) {
	if f.dueErr != nil {
		return nil, f.dueErr
	}
	return f.MemoryStore.due(ctx, now, targets, after, limit)
}

func (f failingStore) tx(ctx context.Context, fn func(context.Context, writer) error) error {
	if f.txErr != nil {
		return f.txErr
	}
	return f.MemoryStore.tx(ctx, fn)
}

func TestSweepFailures(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := NewMemoryStore()
	setup, _ := New(m, Config{Now: func() time.Time { return now }})
	k := MustRegister(setup, validSpec())
	p, _ := k.Start(ctx, Start[item]{})
	if _, err := k.Fire(ctx, p.ID, "wait", Change[item]{}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour)
	boom := errors.New("boom")
	for name, store := range map[string]failingStore{
		"due": {MemoryStore: m, dueErr: boom},
		"tx":  {MemoryStore: m, txErr: boom},
	} {
		var buf bytes.Buffer
		e, _ := New(store, Config{Now: func() time.Time { return now }, Logger: slog.New(slog.NewTextHandler(&buf, nil))})
		MustRegister(e, validSpec())
		if n, err := e.Sweep(ctx); n != 0 || !errors.Is(err, boom) {
			t.Fatalf("%s: swept %d, %v", name, n, err)
		}
	}
	// SweepJob runs Sweep.
	job := setup.SweepJob(time.Second)
	if job.Name != "tide-sweep" || job.Overlap != tick.Skip || job.Timeout != time.Second || job.Schedule == nil {
		t.Fatalf("job %+v", job)
	}
	if err := job.Run(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := k.Get(ctx, p.ID)
	if got.State != "queued" {
		t.Fatalf("state %q after the job", got.State)
	}
}

func TestHooksOnCorruptData(t *testing.T) {
	ctx := t.Context()
	m := NewMemoryStore()
	e, _ := New(m, Config{})
	spec := validSpec()
	spec.OnEntry = func(context.Context, Entry[item]) ([]dove.Message, error) { return nil, nil }
	spec.DeadlineFor = func(Entry[item]) time.Time { return time.Time{} }
	k := MustRegister(e, spec)
	p, err := k.Start(ctx, Start[item]{})
	if err != nil {
		t.Fatal(err)
	}
	q, err := k.Fire(ctx, p.ID, "wait", Change[item]{})
	if err != nil || q.Deadline.IsZero() {
		t.Fatalf("a zero DeadlineFor falls back to Timeouts: %+v, %v", q, err)
	}
	corrupt := func(id string) {
		r := m.rows[id]
		r.Data = []byte("{")
		m.rows[id] = r
	}
	p, _ = k.Start(ctx, Start[item]{})
	corrupt(p.ID)
	if _, err := k.Fire(ctx, p.ID, "wait", Change[item]{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("deadline of corrupt data: %v", err)
	}
	if _, err := k.ClaimNextWith(ctx, Claim[item]{Event: "start", Owner: "w", TTL: time.Minute,
		Filter: Filter[item]{Match: func(Process[item]) bool { return true }}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("match on corrupt data: %v", err)
	}
	if _, err := k.Cancel(ctx, p.ID, Change[item]{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("entry of corrupt data: %v", err)
	}
}

// TestSweepPastFailures checks that processes which keep failing at the
// head of the queue do not hide due processes behind them.
func TestSweepPastFailures(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	e, _ := New(NewMemoryStore(), Config{SweepBatch: 2, Now: func() time.Time { return now },
		Logger: slog.New(slog.DiscardHandler)})
	spec := validSpec()
	boom := errors.New("boom")
	spec.OnEntry = func(_ context.Context, en Entry[item]) ([]dove.Message, error) {
		if en.Trigger == Deadline && en.Data.Name == "poison" {
			return nil, boom
		}
		return nil, nil
	}
	k := MustRegister(e, spec)
	var good string
	for _, name := range []string{"poison", "poison", "poison", "good"} {
		p, err := k.Start(ctx, Start[item]{Data: item{Name: name}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := k.Fire(ctx, p.ID, "wait", Change[item]{}); err != nil {
			t.Fatal(err)
		}
		good = p.ID
	}
	now = now.Add(time.Hour)
	n, err := e.Sweep(ctx)
	if n != 1 || !errors.Is(err, boom) {
		t.Fatalf("swept %d, %v", n, err)
	}
	if got, _ := k.Get(ctx, good); got.State != "queued" {
		t.Fatalf("good process in %q", got.State)
	}
}
