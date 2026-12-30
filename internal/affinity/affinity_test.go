package affinity_test

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/state"
)

func TestBindingSurvivesRestartAndIsGroupScoped(t *testing.T) {
	root := t.TempDir()
	s := affinity.New(root)
	if err := s.Put("one", "thread", affinity.Binding{Subscription: "a", Account: "account"}); err != nil {
		t.Fatal(err)
	}
	b, found, err := affinity.New(root).Get("one", "thread")
	if err != nil || !found || b.Subscription != "a" || b.Account != "account" {
		t.Fatalf("binding: %+v %v %v", b, found, err)
	}
	_, found, err = s.Get("two", "thread")
	if err != nil || found {
		t.Fatalf("other group: %v %v", found, err)
	}
}

func TestKeyBindingPersistsAndCanBeReassigned(t *testing.T) {
	root := t.TempDir()
	chooseA := func(old *affinity.Binding) (affinity.Binding, error) {
		if old != nil {
			t.Fatalf("unexpected old binding: %+v", old)
		}
		return affinity.Binding{Subscription: "a", Account: "account-a"}, nil
	}
	if _, err := affinity.New(root).ReconcileKey(context.Background(), "g", "key", chooseA); err != nil {
		t.Fatal(err)
	}
	got, err := affinity.New(root).ReconcileKey(context.Background(), "g", "key", func(old *affinity.Binding) (affinity.Binding, error) {
		if old == nil || old.Subscription != "a" {
			t.Fatalf("missing persisted binding: %+v", old)
		}
		return affinity.Binding{Subscription: "b", Account: "account-b"}, nil
	})
	if err != nil || got.Subscription != "b" {
		t.Fatalf("binding %+v: %v", got, err)
	}
	got, err = affinity.New(root).ReconcileKey(context.Background(), "g", "key", func(old *affinity.Binding) (affinity.Binding, error) { return *old, nil })
	if err != nil || got.Subscription != "b" {
		t.Fatalf("binding %+v: %v", got, err)
	}
}

func TestConcurrentConversationAssignment(t *testing.T) {
	for _, backend := range []string{"SQLite", "PostgreSQL"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "PostgreSQL" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			dir := t.TempDir()
			stores := make([]*affinity.Store, 2)
			for i := range stores {
				db, err := state.Open(dir)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { db.Close() })
				stores[i] = affinity.FromStore(db)
			}
			expected := affinity.Binding{Subscription: dir, Account: "account"}
			var creates atomic.Int64
			var workers sync.WaitGroup
			for i, store := range stores {
				workers.Go(func() {
					thread := ""
					if i == 1 {
						thread = "thread"
					}
					got, err := store.ReconcileOwner(t.Context(), "group", dir, thread, "session", func(existing *affinity.Binding) (affinity.Binding, error) {
						if existing != nil {
							return *existing, nil
						}
						creates.Add(1)
						return expected, nil
					})
					if err != nil || got != expected {
						t.Errorf("assignment = %+v, %v", got, err)
					}
				})
			}
			workers.Wait()
			totals, err := stores[0].ConversationCounts()
			if creates.Load() != 1 || err != nil || totals[expected.Subscription] != 1 {
				t.Fatalf("creations = %d, counts = %v, err = %v", creates.Load(), totals, err)
			}
		})
	}
}
