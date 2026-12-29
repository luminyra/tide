package tide

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestMemoryUndo(t *testing.T) {
	for _, panics := range []bool{false, true} {
		t.Run(fmt.Sprintf("panic=%v", panics), func(t *testing.T) {
			ctx := t.Context()
			m := NewMemoryStore()
			a := record{ID: "a", Kind: "job", Key: "one", Version: 1}
			b := record{ID: "b", Kind: "job", Key: "two"}
			if err := m.tx(ctx, func(ctx context.Context, w writer) error { _, _, err := w.insert(ctx, a); return err }); err != nil {
				t.Fatal(err)
			}
			fail := errors.New("rollback")
			func() {
				if panics {
					defer func() {
						if recover() != fail {
							t.Fatal("expected rollback panic")
						}
					}()
				}
				err := m.tx(ctx, func(ctx context.Context, w writer) error {
					w.afterCommit(ctx, func(context.Context) { t.Fatal("commit callback on rollback") })
					if _, _, err := w.insert(ctx, b); err != nil {
						return err
					}
					return m.tx(ctx, func(ctx context.Context, w writer) error {
						for _, r := range []record{a, b, a} {
							r.Version++
							if err := w.update(ctx, r, 0); err != nil {
								return err
							}
						}
						if r, err := m.byKey(ctx, b.Kind, b.Key); err != nil || r.Version != 1 {
							t.Fatal("missing uncommitted update")
						}
						if panics {
							panic(fail)
						}
						return fail
					})
				})
				if err != fail {
					t.Fatalf("unexpected error %v", err)
				}
			}()
			if got, err := m.get(ctx, a.Kind, a.ID); err != nil || got.Version != 1 {
				t.Fatal("original row not restored")
			}
			if _, err := m.byKey(ctx, b.Kind, b.Key); !errors.Is(err, ErrNotFound) {
				t.Fatal("key survived rollback")
			}
			if _, err := m.get(ctx, b.Kind, b.ID); !errors.Is(err, ErrNotFound) {
				t.Fatal("row survived rollback")
			}
		})
	}
}

func BenchmarkMemoryUpdate(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			m := NewMemoryStore()
			for i := range size {
				id := fmt.Sprint(i)
				m.rows[id] = record{ID: id, Kind: "job", Key: id}
				m.keys[[2]string{"job", id}] = id
			}
			r := m.rows["0"]
			b.ReportAllocs()
			for b.Loop() {
				if err := m.tx(b.Context(), func(ctx context.Context, w writer) error { return w.update(ctx, r, 0) }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
