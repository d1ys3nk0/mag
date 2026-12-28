package metrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/provider"
)

type pollingSource func(context.Context) (provider.Status, error)

func (f pollingSource) Status(ctx context.Context) (provider.Status, error) { return f(ctx) }

func TestScrapeUsesCachedSnapshotsAndIsolatesSubscriptionFailure(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	failed := make(chan struct{}, 1)
	var calls atomic.Int64
	collection, stop := StartCollection(t.Context(), 100*time.Millisecond, map[string]StatusReader{
		"primary": pollingSource(func(context.Context) (provider.Status, error) {
			calls.Add(1)
			select {
			case failed <- struct{}{}:
			default:
			}
			return provider.Status{}, provider.UsageError{Reason: "throttled", Err: errors.New("synthetic")}
		}),
		"other": pollingSource(func(context.Context) (provider.Status, error) {
			return provider.Status{Usage: []provider.UsageSample{{Name: "credits_balance", Value: 9}}}, nil
		}),
	}, map[string]provider.UsageReading{
		"other":   {Samples: []provider.UsageSample{{Name: "credits_balance", Value: 9}}, Finished: time.Now()},
		"primary": {Samples: []provider.UsageSample{{Name: "credits_balance", Value: 0}}, Finished: time.Now()},
	})
	defer stop()
	h := Handler(store, collection, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer fixture" }, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized scrape returned %d", w.Code)
	}
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("subscription did not poll")
	}
	stop()
	before := calls.Load()
	for range 2 {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		r.Header.Set("Authorization", "Bearer fixture")
		h.ServeHTTP(w, r)
		for _, expected := range []string{
			`chatgpt_credits_balance{subscription="primary"} 0`,
			`chatgpt_credits_balance{subscription="other"} 9`,
			`chatgpt_usage_scrape_success{subscription="primary"} 0`,
			`chatgpt_usage_scrape_success{subscription="other"} 1`,
			`chatgpt_usage_scrape_errors_total{reason="throttled",subscription="primary"} 1`,
		} {
			if !strings.Contains(w.Body.String(), expected) {
				t.Errorf("missing %s", expected)
			}
		}
	}
	if calls.Load() != before {
		t.Fatalf("scrape contacted the provider")
	}
}
