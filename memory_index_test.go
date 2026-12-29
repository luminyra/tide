package tide

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func BenchmarkMemoryIndex50000(b *testing.B) {
	m := NewMemoryStore()
	now := time.Unix(100, 0)
	for i := range 50000 {
		id := fmt.Sprintf("%05d", i)
		owner := fmt.Sprintf("worker-%03d", i%100)
		r := record{ID: id, Key: id, Kind: "job", State: "running", Subject: owner, LeaseOwner: owner, LeaseExpires: now.Add(time.Minute)}
		if i >= 40000 {
			r.State = "queued"
			r.LeaseOwner = ""
			r.LeaseExpires = time.Time{}
		}
		if err := m.tx(b.Context(), func(ctx context.Context, w writer) error { _, _, err := w.insert(ctx, r); return err }); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("renew", func(b *testing.B) {
		q := Query{LeaseOwner: "worker-099", States: []State{"running"}, LeaseExpiresBy: now}
		b.ReportAllocs()
		for b.Loop() {
			rows, err := m.list(b.Context(), "job", q, "", 1001)
			if err != nil || len(rows) != 0 {
				b.Fatal(err)
			}
		}
	})
	b.Run("next", func(b *testing.B) {
		sel := selector{subjects: []string{"worker-099", "*"}}
		b.ReportAllocs()
		for b.Loop() {
			if err := m.tx(b.Context(), func(ctx context.Context, w writer) error {
				got, err := w.next(ctx, "job", []State{"queued"}, now, sel)
				if err != nil || got.ID != "40099" {
					b.Fatalf("next: %s, %v", got.ID, err)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestMemoryIndexRollback(t *testing.T) {
	m := NewMemoryStore()
	ctx := t.Context()
	now := time.Unix(100, 0)
	states := []State{"queued", "retry"}
	a := record{Kind: "job", ID: "a", Key: "a", State: "queued", Subject: "worker"}
	b := record{Kind: "job", ID: "b", Key: "b", State: "retry", Subject: "*"}
	c := record{Kind: "job", ID: "c", Key: "c", State: "queued", Subject: "worker"}
	if err := m.tx(ctx, func(ctx context.Context, w writer) error {
		for _, r := range []record{c, a, b} {
			if _, _, err := w.insert(ctx, r); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	check := func(ctx context.Context, q Query, after, want string) {
		t.Helper()
		rows, err := m.list(ctx, "job", q, after, 1)
		if err != nil || (want == "" && len(rows) != 0) || (want != "" && (len(rows) != 1 || rows[0].ID != want)) {
			t.Fatalf("list %+v after %s: got %v, %v, want %q", q, after, rows, err, want)
		}
	}
	leased := Query{States: []State{"running"}, LeaseOwner: "worker"}
	ready := Query{States: []State{"queued"}, Subject: "worker"}
	rollback := errors.New("rollback")
	err := m.tx(ctx, func(ctx context.Context, w writer) error {
		updated := a
		updated.State, updated.LeaseOwner = "running", "worker"
		if err := w.update(ctx, updated, 0); err != nil {
			return err
		}
		check(ctx, leased, "", "a")
		check(ctx, ready, "", "c")
		updated.LeaseOwner = "other"
		if err := w.update(ctx, updated, 0); err != nil {
			return err
		}
		check(ctx, leased, "", "")
		check(ctx, Query{LeaseOwner: "other"}, "", "a")
		return rollback
	})
	if err != rollback {
		t.Fatal(err)
	}
	check(ctx, leased, "", "")
	check(ctx, Query{LeaseOwner: "other"}, "", "")
	check(ctx, ready, "", "a")
	check(ctx, ready, "a", "c")
	check(ctx, Query{}, "a", "b")
	if err := m.tx(ctx, func(ctx context.Context, w writer) error {
		sel := selector{subjects: []string{"worker", "*"}, scan: 1, match: func(record) (bool, error) { return false, nil }}
		_, err := w.next(ctx, "job", states, now, sel)
		if scan, ok := errors.AsType[*ScanError](err); !ok || scan.After != "a" {
			t.Fatalf("expected scan cursor a, got %v", err)
		}
		sel.match = nil
		for _, id := range []string{"a", "b", "c"} {
			r, err := w.next(ctx, "job", states, now, sel)
			if err != nil || r.ID != id {
				t.Fatalf("after %s: got %s, %v, want %s", sel.after, r.ID, err, id)
			}
			sel.after = id
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
