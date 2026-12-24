package affinity_test

import (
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
