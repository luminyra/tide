//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/tide"
	"github.com/luminyra/tide/tidetest"
)

func postgres() database {
	return database{
		dialect:  cask.Postgres,
		postgres: true,
		open: func(t *testing.T) *sql.DB {
			dsn := os.Getenv("POSTGRES_DSN")
			if dsn == "" {
				t.Skip("set POSTGRES_DSN or run make integration")
			}
			pool, err := sql.Open("pgx", dsn)
			if err != nil {
				t.Fatal(err)
			}
			pool.SetMaxOpenConns(16)
			t.Cleanup(func() { _ = pool.Close() })
			if err := pool.PingContext(t.Context()); err != nil {
				t.Fatal(err)
			}
			return pool
		},
	}
}

func TestIntegrationPostgresStore(t *testing.T) {
	tidetest.Run(t, postgres().harness())
}

func TestIntegrationPostgresTransactions(t *testing.T) {
	testTransactions(t, postgres())
}

func TestIntegrationPostgresQualifiedTable(t *testing.T) {
	ctx := t.Context()
	f := postgres().fixture(t, true)
	store, err := tide.NewSQLStore(f.db, tide.SQLConfig{Table: "public.tide_jobs"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.ExecContext(ctx, "DROP TABLE IF EXISTS public.tide_jobs"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range store.Schema() {
		if _, err := f.pool.ExecContext(ctx, stmt); err != nil {
			t.Fatal(stmt, err)
		}
	}
	engine, _ := tide.New(store, tide.Config{})
	jobs := tide.MustRegister(engine, tidetest.JobSpec())
	if _, err := jobs.Start(ctx, tide.Start[tidetest.Job]{}); err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, "SELECT count(*) FROM public.tide_jobs"); n != 1 {
		t.Fatalf("%d rows", n)
	}
}

// Call is the data of a tool call that needs approval before a remote
// executor runs it, the shape dock and crew give tide.
type Call struct {
	Tool     string `json:"tool"`
	Approver string `json:"approver,omitempty"`
}

func callSpec() tide.Spec[Call] {
	return tide.Spec[Call]{
		Kind:      "call",
		States:    []tide.State{"pending", "queued", "running", "succeeded", "failed", "unknown", "denied", "expired", "canceled"},
		Initial:   "pending",
		Final:     []tide.State{"succeeded", "failed", "denied", "expired", "canceled"},
		Reconcile: []tide.State{"unknown"},
		Canceled:  "canceled",
		Events: []tide.Event{
			{Name: "approve", From: []tide.State{"pending"}, To: "queued"},
			{Name: "deny", From: []tide.State{"pending"}, To: "denied"},
			{Name: "expire", From: []tide.State{"pending"}, To: "expired", On: tide.Deadline},
			{Name: "start", From: []tide.State{"queued"}, To: "running", Claim: true},
			{Name: "succeed", From: []tide.State{"running"}, To: "succeeded", Leased: true},
			{Name: "fail", From: []tide.State{"running"}, To: "failed", Leased: true},
			{Name: "lost", From: []tide.State{"running"}, To: "unknown", On: tide.LeaseExpiry},
			{Name: "confirm", From: []tide.State{"unknown"}, To: "succeeded"},
			{Name: "deny-unknown", From: []tide.State{"unknown"}, To: "failed"},
		},
		Timeouts: map[tide.State]time.Duration{"pending": 10 * time.Minute},
	}
}

type recorder struct {
	mu   sync.Mutex
	msgs []dove.Message
}

func (r *recorder) Publish(_ context.Context, msgs ...dove.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, msgs...)
	return nil
}

func (r *recorder) all() []dove.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.msgs)
}

// outboxFixture is a PostgreSQL store whose transitions stage messages in
// a real dove/outbox.
type outboxFixture struct {
	pool  *sql.DB
	db    *cask.DB
	box   *outbox.Outbox
	clock *tidetest.Clock
	calls *tide.Kind[Call]
	eng   *tide.Engine
}

func newOutboxFixture(t *testing.T, fresh bool, clock *tidetest.Clock) *outboxFixture {
	t.Helper()
	ctx := t.Context()
	f := postgres().fixture(t, fresh)
	box, err := outbox.New(f.pool, outbox.Config{Dialect: outbox.Postgres, Table: "tide_test_outbox"})
	if err != nil {
		t.Fatal(err)
	}
	if fresh {
		for _, table := range []string{"tide_test_outbox", "tide_test_outbox_lanes", "tide_test_outbox_dedup"} {
			if _, err := f.pool.ExecContext(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, stmt := range box.Schema() {
		if _, err := f.pool.ExecContext(ctx, stmt); err != nil {
			t.Fatal(stmt, err)
		}
	}
	store, err := tide.NewSQLStore(f.db, tide.SQLConfig{Outbox: box})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := tide.New(store, tide.Config{Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	return &outboxFixture{pool: f.pool, db: f.db, box: box, clock: clock, eng: eng, calls: tide.MustRegister(eng, callSpec())}
}

// relayUntil runs a relay until want messages arrived at rec.
func (f *outboxFixture) relayUntil(t *testing.T, rec *recorder, want int) {
	t.Helper()
	relay := f.box.Relay(rec, outbox.RelayConfig{Interval: 20 * time.Millisecond})
	if err := relay.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = relay.Shutdown(ctx)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for len(rec.all()) < want {
		if time.Now().After(deadline) {
			t.Fatalf("relay delivered %d of %d", len(rec.all()), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // nothing more arrives
}

func TestIntegrationPostgresCrashPoints(t *testing.T) {
	ctx := t.Context()
	clock := tidetest.NewClock()
	f := newOutboxFixture(t, true, clock)

	p, err := f.calls.Start(ctx, tide.Start[Call]{Key: "call-1", Data: Call{Tool: "deploy"}})
	if err != nil {
		t.Fatal(err)
	}
	// Approve: the transition and the dispatch message commit together, and
	// the program crashes before any relay publishes it.
	if _, err := f.calls.Fire(ctx, p.ID, "approve", tide.Change[Call]{
		Update:   func(c *Call) error { c.Approver = "alice"; return nil },
		Messages: []dove.Message{{ID: "dispatch-" + p.ID, Topic: "calls.dispatch", Key: p.ID, Payload: []byte(p.ID)}},
	}); err != nil {
		t.Fatal(err)
	}
	// A duplicate approval stages nothing.
	if _, err := f.calls.Fire(ctx, p.ID, "approve", tide.Change[Call]{Messages: []dove.Message{{Topic: "calls.dispatch"}}}); !errors.Is(err, tide.ErrDuplicate) {
		t.Fatalf("second approve: %v", err)
	}

	// After the restart a new relay delivers the committed message once.
	g := newOutboxFixture(t, false, clock)
	rec := &recorder{}
	g.relayUntil(t, rec, 1)
	msgs := rec.all()
	if len(msgs) != 1 || msgs[0].ID != "dispatch-"+p.ID {
		t.Fatalf("delivered %+v", msgs)
	}

	// After publication: the dispatcher handles the message, and a
	// redelivery of it, as the relay may send after a crash, claims nothing
	// more.
	var leases []tide.Lease
	handle := func(m dove.Message) {
		c, err := g.calls.Claim(ctx, string(m.Payload), "start", "worker-1", time.Minute)
		switch {
		case err == nil:
			leases = append(leases, c.Lease)
		case errors.Is(err, tide.ErrDuplicate), errors.Is(err, tide.ErrLeased):
		default:
			t.Fatal(err)
		}
	}
	handle(msgs[0])
	handle(msgs[0])
	if len(leases) != 1 || leases[0].Generation != 1 {
		t.Fatalf("leases %+v", leases)
	}
	// The executor records the external request, the external system
	// completes it, and the executor crashes before writing the result.
	if _, err := g.calls.Report(ctx, p.ID, leases[0], tide.Report{ExternalID: "remote-77", Checkpoint: "submitted"}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	h := newOutboxFixture(t, false, clock)
	if n, err := h.eng.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("swept %d, %v", n, err)
	}
	got, err := h.calls.Get(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "unknown" || got.ExternalID != "remote-77" || got.Checkpoint != "submitted" || got.Data.Approver != "alice" {
		t.Fatalf("after the crash %+v", got)
	}
	// The executor's late result is not taken: the process waits for
	// reconciliation, which asks the remote system about remote-77.
	if _, err := h.calls.Fire(ctx, p.ID, "succeed", tide.Change[Call]{Lease: leases[0]}); !errors.Is(err, tide.ErrTransition) {
		t.Fatalf("late result: %v", err)
	}
	if _, err := h.calls.ClaimNext(ctx, "start", "worker-2", time.Minute); !errors.Is(err, tide.ErrNoWork) {
		t.Fatalf("reclaimed: %v", err)
	}
	done, err := h.calls.Fire(ctx, p.ID, "confirm", tide.Change[Call]{Result: map[string]string{"remote": "remote-77"}})
	if err != nil || done.State != "succeeded" {
		t.Fatalf("confirm %+v, %v", done, err)
	}
}

// TestIntegrationPostgresTwoEngines races a sweeper on one engine against
// decisions on another, each with its own pool, as two replicas would.
func TestIntegrationPostgresTwoEngines(t *testing.T) {
	ctx := t.Context()
	clock := tidetest.NewClock()
	a := newOutboxFixture(t, true, clock)
	b := newOutboxFixture(t, false, clock)
	const n = 40
	ids := make([]string, n)
	for i := range ids {
		p, err := a.calls.Start(ctx, tide.Start[Call]{})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = p.ID
	}
	clock.Advance(10 * time.Minute)
	var wg sync.WaitGroup
	var approved, swept atomic.Int32
	for range 2 {
		wg.Go(func() {
			k, err := a.eng.Sweep(ctx)
			if err != nil {
				t.Error(err)
			}
			swept.Add(int32(k))
		})
	}
	for _, id := range ids {
		wg.Go(func() {
			_, err := b.calls.Fire(ctx, id, "approve", tide.Change[Call]{Messages: []dove.Message{{Topic: "calls.dispatch", Key: id}}})
			switch {
			case err == nil:
				approved.Add(1)
			case !errors.Is(err, tide.ErrFinished):
				t.Error(err)
			}
		})
	}
	wg.Wait()
	k, err := a.eng.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	swept.Add(int32(k))
	if int(approved.Load()+swept.Load()) != n {
		t.Fatalf("%d approved + %d expired != %d", approved.Load(), swept.Load(), n)
	}
	var staged int
	if err := a.pool.QueryRowContext(ctx, "SELECT count(*) FROM tide_test_outbox").Scan(&staged); err != nil {
		t.Fatal(err)
	}
	if staged != int(approved.Load()) {
		t.Fatalf("%d messages for %d approvals", staged, approved.Load())
	}
	for _, id := range ids {
		p, err := b.calls.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if p.Version != 2 {
			t.Fatalf("%s: version %d", id, p.Version)
		}
	}
}

func TestIntegrationPostgresUpgrade(t *testing.T) { testUpgrade(t, postgres()) }
