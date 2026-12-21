package subscription_test

import (
	"errors"
	"testing"

	"github.com/d1ys3nk0/stp/internal/subscription"
)

func TestAcquireAllRollsBackOnBusy(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	m, err := subscription.Open(map[string]string{"a": "chatgpt", "b": "chatgpt"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Acquire("b")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := m.AcquireAll(); !errors.Is(err, subscription.ErrBusy) {
		t.Fatalf("AcquireAll: %v", err)
	}
	a, err := m.Acquire("a")
	if err != nil {
		t.Fatalf("lock was not rolled back: %v", err)
	}
	a.Close()
}
