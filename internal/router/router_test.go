package router_test

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"github.com/d1ys3nk0/stp/internal/config"
	"github.com/d1ys3nk0/stp/internal/provider"
	"github.com/d1ys3nk0/stp/internal/router"
	"github.com/d1ys3nk0/stp/internal/subscription"
)

type fake struct{ account string }

func (f *fake) Login(context.Context, string, string) error         { return nil }
func (f *fake) Status(context.Context) (provider.Status, error)     { return provider.Status{}, nil }
func (f *fake) ReadStatus(context.Context) (provider.Status, error) { return provider.Status{}, nil }
func (f *fake) Target(method, path string) (*url.URL, int) {
	return &url.URL{Scheme: "https", Host: "example.test", Path: path}, 0
}
func (f *fake) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Chatgpt-Account-Id": []string{f.account}, "Authorization": []string{"Bearer token"}}, 1, nil
}
func (f *fake) Invalidate(uint64) {}
func TestConversationBindingSurvivesRestart(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}, Strategy: "round-robin"}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	resolve := func(r *router.Router, id string) string {
		route, code := r.Resolve("POST", "/v1/responses")
		if code != 0 {
			t.Fatal(code)
		}
		h := http.Header{"Thread-Id": []string{id}}
		s, code := route.Select(context.Background(), h)
		if code != 0 {
			t.Fatal(code)
		}
		auth, _, err := s.Authorization(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return auth.Get("Chatgpt-Account-Id")
	}
	r := router.New(cfg, reg)
	if got := resolve(r, "one"); got != "a" {
		t.Fatal(got)
	}
	if got := resolve(r, "two"); got != "b" {
		t.Fatal(got)
	}
	if got := resolve(router.New(cfg, reg), "one"); got != "a" {
		t.Fatal(got)
	}
}

func TestRemovedMemberAndMissingIdentity(t *testing.T) {
	root := t.TempDir()
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{}); code != http.StatusBadRequest {
		t.Fatal(code)
	}
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"x"}}); code != 0 {
		t.Fatal(code)
	}
	cfg.Groups["default"] = config.Group{Subscriptions: []string{"b"}}
	route, _ = router.New(cfg, reg).Resolve("POST", "/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"x"}}); code != http.StatusConflict {
		t.Fatal(code)
	}
}

type revoked struct {
	fake
	checks int
}

func (f *revoked) Authorization(context.Context) (http.Header, uint64, error) {
	f.checks++
	return nil, 0, provider.ErrReauthenticate
}
func TestRevokedMemberIsNotRevalidated(t *testing.T) {
	bad := &revoked{fake: fake{"a"}}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: bad}, "b": {Client: &fake{"b"}}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/v1/responses")
	for _, id := range []string{"x", "y", "z"} {
		if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{id}}); code != 0 {
			t.Fatal(code)
		}
	}
	if bad.checks != 1 {
		t.Fatalf("revoked authorization attempts: %d", bad.checks)
	}
}

func TestChangedAccountConflictsAndConcurrentRequestsStayPinned(t *testing.T) {
	root := t.TempDir()
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/v1/responses")
	results := make(chan string, 20)
	for i := 0; i < 20; i++ {
		go func() {
			s, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"same"}})
			if code != 0 {
				results <- "error"
				return
			}
			h, _, _ := s.Authorization(context.Background())
			results <- h.Get("Chatgpt-Account-Id")
		}()
	}
	first := <-results
	for i := 1; i < 20; i++ {
		if got := <-results; got != first {
			t.Fatalf("binding changed from %s to %s", first, got)
		}
	}
	reg.Subscriptions[first].Client = &fake{"changed"}
	route, _ = router.New(cfg, reg).Resolve("POST", "/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"same"}}); code != http.StatusConflict {
		t.Fatal(code)
	}
}
