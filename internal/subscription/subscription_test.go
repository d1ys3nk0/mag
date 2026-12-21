package subscription_test

import (
	"context"
	"errors"
	"github.com/d1ys3nk0/stp/internal/config"
	"testing"

	"github.com/d1ys3nk0/stp/internal/subscription"
)

func TestAcquireAllRollsBackOnBusy(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	m, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Acquire("b", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := m.Start(context.Background(), &config.Config{Subscriptions: map[string]config.Subscription{"a": {Provider: "chatgpt"}, "b": {Provider: "chatgpt"}}}); !errors.Is(err, subscription.ErrBusy) {
		t.Fatalf("AcquireAll: %v", err)
	}
	a, err := m.Acquire("a", "chatgpt")
	if err != nil {
		t.Fatalf("lock was not rolled back: %v", err)
	}
	a.Close()
}
