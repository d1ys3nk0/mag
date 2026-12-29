package affinity_test

import (
	"context"
	"github.com/d1ys3nk0/mag/internal/affinity"
	"testing"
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
