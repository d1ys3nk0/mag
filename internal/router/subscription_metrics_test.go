package router

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func TestSubscriptionMetricsExposeConfiguredPolicyAndEligibility(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"team": {Subscriptions: []string{"work"}}}}
	r := New(cfg, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{}})
	var out bytes.Buffer
	r.WriteSubscriptionMetrics(&out)
	for _, want := range []string{`mag_subscription_quota_policy_percent{group="team",window="default",threshold="stop_new"} 10`, `mag_subscription_eligible{group="team",subscription="work",scope="new"} 0`} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %s", want, out.String())
		}
	}
}

func TestSubscriptionMetricsCountConversationOnceAcrossAliases(t *testing.T) {
	cfg := &config.Config{Subscriptions: map[string]config.Subscription{"work": {}}, Groups: map[string]config.Group{"team": {Subscriptions: []string{"work"}}}}
	r := New(cfg, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{}})
	choose := func(existing *affinity.Binding) (affinity.Binding, error) {
		if existing != nil {
			return *existing, nil
		}
		return affinity.Binding{Subscription: "work", Account: "synthetic"}, nil
	}
	if _, err := r.bindings.ReconcileOwner(context.Background(), "team", "owner", "thread", "session", choose); err != nil {
		t.Fatal(err)
	}
	if _, err := r.bindings.ReconcileOwner(context.Background(), "team", "owner", "", "session", choose); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	r.WriteSubscriptionMetrics(&out)
	if !strings.Contains(out.String(), `mag_subscription_bindings{subscription="work"} 1`) {
		t.Fatal(out.String())
	}
}
