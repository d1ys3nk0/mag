package router

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/provider"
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

type quotaMetricsClient struct {
	status provider.Status
	err    error
}

func (*quotaMetricsClient) Login(context.Context, string, string) error       { return nil }
func (c *quotaMetricsClient) Status(context.Context) (provider.Status, error) { return c.status, c.err }
func (c *quotaMetricsClient) ReadStatus(ctx context.Context) (provider.Status, error) {
	return c.Status(ctx)
}
func (*quotaMetricsClient) Target(string, string) (*url.URL, int) { return nil, 0 }
func (*quotaMetricsClient) Authorization(context.Context) (http.Header, uint64, error) {
	return nil, 0, nil
}
func (*quotaMetricsClient) Invalidate(uint64) {}

func TestEligibilityRetainsUnknownAndLastValidQuotaAfterFailedPoll(t *testing.T) {
	client := &quotaMetricsClient{err: errors.New("unavailable")}
	group := config.Group{Subscriptions: []string{"work"}}
	cfg := &config.Config{Groups: map[string]config.Group{"team": group}}
	r := New(cfg, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"work": {Client: client}}})
	check := func(want string) {
		t.Helper()
		var out bytes.Buffer
		r.WriteSubscriptionMetrics(&out)
		if !strings.Contains(out.String(), `mag_subscription_eligible{group="team",subscription="work",scope="new"} `+want) {
			t.Fatal(out.String())
		}
	}
	r.quotaLevel(context.Background(), "work", client, group)
	check("NaN")
	client.err = nil
	r.quota["work"] = quotaObservation{}
	r.quotaLevel(context.Background(), "work", client, group)
	check("NaN")
	client.status.Windows = []provider.Window{{DurationSeconds: 3600, UsedPercent: 95}}
	r.quota["work"] = quotaObservation{}
	r.quotaLevel(context.Background(), "work", client, group)
	check("0")
	client.err = errors.New("unavailable")
	prior := r.quota["work"]
	prior.checkedAt = time.Now().Add(-time.Minute)
	r.quota["work"] = prior
	r.quotaLevel(context.Background(), "work", client, group)
	check("0")
}

func TestProviderQuotaCountsOncePerAdmittedSocketTurn(t *testing.T) {
	client := &quotaMetricsClient{}
	group := config.Group{Subscriptions: []string{"work"}}
	r := New(&config.Config{Groups: map[string]config.Group{"team": group}}, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"work": {Client: client}}})
	s := &source{Client: client, router: r, name: "work", group: group, groupName: "team"}
	s.QuotaRejected(time.Now().Add(time.Hour))
	s.QuotaRejected(time.Now().Add(time.Hour))
	check := func(want string) {
		t.Helper()
		var out bytes.Buffer
		r.WriteSubscriptionMetrics(&out)
		if !strings.Contains(out.String(), `mag_subscription_quota_rejections_total{group="team",subscription="work",reason="provider"} `+want) {
			t.Fatal(out.String())
		}
	}
	check("1")
	if s.AllowTurn(context.Background()) {
		t.Fatal("quota-exhausted turn admitted")
	}
	check("1")
	// The persisted exhaustion is cleared after provider status confirms recovery.
	client.status.Windows = []provider.Window{{DurationSeconds: 3600, UsedPercent: 10}}
	r.quota["work"] = quotaObservation{exhaustedUnknown: true}
	_, err := r.bindings.Quota(context.Background(), "work", func(*affinity.QuotaRejection) (*affinity.QuotaRejection, error) {
		return &affinity.QuotaRejection{Unknown: true, Until: permanentlyUnavailable}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !s.AllowTurn(context.Background()) {
		t.Fatal("recovered turn was not admitted")
	}
	s.QuotaRejected(time.Now().Add(time.Hour))
	check("2")
}

func TestPeerClearsPublishedQuotaRejection(t *testing.T) {
	root := t.TempDir()
	config := &config.Config{}
	reg := &subscription.Registry{Root: root}
	first, peer := New(config, reg), New(config, reg)
	client := &quotaMetricsClient{}
	group := config.Groups["unused"]
	s := &source{router: first, name: "work"}
	s.QuotaRejected(time.Time{})
	if level := peer.quotaLevel(t.Context(), "work", client, group); level != 2 {
		t.Fatalf("peer quota before clearing: %d", level)
	}
	if _, err := first.bindings.Quota(t.Context(), "work", func(*affinity.QuotaRejection) (*affinity.QuotaRejection, error) {
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if level := peer.quotaLevel(t.Context(), "work", client, group); level != 0 {
		t.Fatalf("peer quota after clearing: %d", level)
	}
}
