package router_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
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
		route, code := r.Resolve("POST", "/default/v1/responses")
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
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"x"}}); code != 0 {
		t.Fatal(code)
	}
	if _, code := route.Select(context.Background(), http.Header{}); code != 0 {
		t.Fatal(code)
	}
	cfg.Groups["default"] = config.Group{Subscriptions: []string{"b"}}
	route, _ = router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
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
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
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
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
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
	route, _ = router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"same"}}); code != http.StatusConflict {
		t.Fatal(code)
	}
}

type cancellationClient struct {
	fake
	entered chan struct{}
}

func (f *cancellationClient) Authorization(ctx context.Context) (http.Header, uint64, error) {
	if ctx.Done() != nil {
		select {
		case f.entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, 0, ctx.Err()
	}
	return f.fake.Authorization(ctx)
}
func TestCanceledSelectionDoesNotDisableSubscription(t *testing.T) {
	c := &cancellationClient{fake: fake{"a"}, entered: make(chan struct{}, 1)}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: c}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { _, code := route.Select(ctx, http.Header{"Thread-Id": []string{"canceled"}}); done <- code }()
	<-c.entered
	cancel()
	if code := <-done; code != http.StatusServiceUnavailable {
		t.Fatal(code)
	}
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"next"}}); code != 0 {
		t.Fatalf("healthy subscription disabled: %d", code)
	}
}

type checkedClient struct {
	fake
	checks atomic.Int32
}

func (f *checkedClient) Status(context.Context) (provider.Status, error) {
	f.checks.Add(1)
	return provider.Status{}, nil
}
func TestUnavailableMemberRecoversWithoutSwitchingPinnedConversation(t *testing.T) {
	a := &checkedClient{fake: fake{"a"}}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: a}, "b": {Client: &fake{"b"}}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	selectID := func(id string) (proxy.Source, int) {
		return route.Select(context.Background(), http.Header{"Thread-Id": []string{id}})
	}
	pinned, code := selectID("pinned")
	if code != 0 {
		t.Fatal(code)
	}
	notifier, ok := pinned.(interface{ Unavailable() })
	if !ok {
		t.Fatal("source cannot report an outage")
	}
	checksBeforeOutage := a.checks.Load()
	notifier.Unavailable()
	if _, code := selectID("pinned"); code != http.StatusServiceUnavailable {
		t.Fatalf("pinned unavailable: %d", code)
	}
	other, code := selectID("new")
	if code != 0 {
		t.Fatal(code)
	}
	h, _, _ := other.Authorization(context.Background())
	if h.Get("Chatgpt-Account-Id") != "b" {
		t.Fatal("new dialog did not skip unavailable subscription")
	}
	if a.checks.Load() != checksBeforeOutage {
		t.Fatal("revalidated before cooldown")
	}
	time.Sleep(5200 * time.Millisecond)
	codes := make(chan int, 12)
	for i := 0; i < 12; i++ {
		go func() { _, code := selectID("pinned"); codes <- code }()
	}
	for i := 0; i < 12; i++ {
		if code := <-codes; code != 0 {
			t.Fatalf("recovery: %d", code)
		}
	}
	if got := a.checks.Load(); got <= checksBeforeOutage {
		t.Fatalf("revalidations: %d", got)
	}
}

func TestCanceledSourceAuthorizationDoesNotAffectConcurrentRequests(t *testing.T) {
	c := &cancellationClient{fake: fake{"a"}, entered: make(chan struct{}, 1)}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: c}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	s, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"first"}})
	if code != 0 {
		t.Fatal(code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, _, err := s.Authorization(ctx); done <- err }()
	<-c.entered
	results := make(chan int, 10)
	for i := 0; i < 10; i++ {
		go func() {
			_, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"next"}})
			results <- code
		}()
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("authorization: %v", err)
	}
	for i := 0; i < 10; i++ {
		if code := <-results; code != 0 {
			t.Fatalf("concurrent request: %d", code)
		}
	}
}

func TestV1GroupAndDefaultRouteAreDistinct(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}, "v1": {Subscriptions: []string{"b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	r := router.New(cfg, reg)
	if _, code := r.Resolve("POST", "/v1/responses"); code != http.StatusNotFound {
		t.Fatalf("bare route returned %d", code)
	}
	for _, tc := range []struct{ path, want string }{{"/default/v1/responses", "a"}, {"/v1/v1/responses", "b"}} {
		route, code := r.Resolve("POST", tc.path)
		if code != 0 {
			t.Fatal(code)
		}
		s, code := route.Select(context.Background(), http.Header{})
		if code != 0 {
			t.Fatal(code)
		}
		h, _, _ := s.Authorization(context.Background())
		if h.Get("Chatgpt-Account-Id") != tc.want {
			t.Fatalf("%s selected %s", tc.path, h.Get("Chatgpt-Account-Id"))
		}
	}
}

func TestSessionThreadAliasTransitions(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	selectAccount := func(r *router.Router, thread, session string) (string, int) {
		route, _ := r.Resolve("POST", "/default/v1/responses")
		h := http.Header{}
		if thread != "" {
			h.Set("thread-id", thread)
		}
		if session != "" {
			h.Set("session-id", session)
		}
		s, code := route.Select(context.Background(), h)
		if code != 0 {
			return "", code
		}
		auth, _, _ := s.Authorization(context.Background())
		return auth.Get("Chatgpt-Account-Id"), 0
	}
	r := router.New(cfg, reg)
	a, code := selectAccount(r, "", "s")
	if code != 0 {
		t.Fatal(code)
	}
	if got, code := selectAccount(r, "t", "s"); code != 0 || got != a {
		t.Fatalf("session to thread: %s %d expected %s", got, code, a)
	}
	if got, code := selectAccount(router.New(cfg, reg), "", "s"); code != 0 || got != a {
		t.Fatalf("restart: %s %d", got, code)
	}
}

func TestSharedSessionThreadsAndIndependentConflicts(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	selectAccount := func(r *router.Router, thread, session string) (string, int) {
		route, _ := r.Resolve("POST", "/default/v1/responses")
		h := http.Header{}
		if thread != "" {
			h.Set("thread-id", thread)
		}
		if session != "" {
			h.Set("session-id", session)
		}
		s, code := route.Select(context.Background(), h)
		if code != 0 {
			return "", code
		}
		auth, _, _ := s.Authorization(context.Background())
		return auth.Get("Chatgpt-Account-Id"), 0
	}
	r := router.New(cfg, reg)
	first, code := selectAccount(r, "thread-1", "shared")
	if code != 0 {
		t.Fatal(code)
	}
	second, code := selectAccount(r, "thread-2", "shared")
	if code != 0 || second == first {
		t.Fatalf("threads: %s %s %d", first, second, code)
	}
	r = router.New(cfg, reg)
	if _, code = selectAccount(r, "", "shared"); code != http.StatusConflict {
		t.Fatalf("ambiguous: %d", code)
	}
	if got, code := selectAccount(r, "thread-1", "shared"); code != 0 || got != first {
		t.Fatalf("first thread %s %d", got, code)
	}
	if got, code := selectAccount(r, "thread-2", "shared"); code != 0 || got != second {
		t.Fatalf("second thread %s %d", got, code)
	}
	x, code := selectAccount(r, "independent", "")
	if code != 0 {
		t.Fatal(code)
	}
	y, code := selectAccount(r, "", "independent-session")
	if code != 0 || x == y {
		t.Fatalf("independent initial: %s %s %d", x, y, code)
	}
	if _, code := selectAccount(r, "independent", "independent-session"); code != http.StatusConflict {
		t.Fatalf("conflicting independent bindings: %d", code)
	}
}

func TestAffinityNamespacesAndConcurrentRouters(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	r := router.New(cfg, reg)
	route, _ := r.Resolve("POST", "/default/v1/responses")
	selectHeader := func(route proxy.Route, h http.Header) (string, int) {
		s, code := route.Select(context.Background(), h)
		if code != 0 {
			return "", code
		}
		auth, _, _ := s.Authorization(context.Background())
		return auth.Get("Chatgpt-Account-Id"), 0
	}
	a, code := selectHeader(route, http.Header{"Thread-Id": []string{"same"}})
	if code != 0 {
		t.Fatal(code)
	}
	b, code := selectHeader(route, http.Header{"Session-Id": []string{"same"}})
	if code != 0 || a == b {
		t.Fatalf("namespace collision %s %s %d", a, b, code)
	}
	routes := make([]proxy.Route, 12)
	for i := range routes {
		routes[i], _ = router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	}
	results := make(chan string, len(routes))
	for _, route := range routes {
		go func(route proxy.Route) {
			got, code := selectHeader(route, http.Header{"Thread-Id": []string{"concurrent"}, "Session-Id": []string{"shared"}})
			if code != 0 {
				results <- "error"
				return
			}
			results <- got
		}(route)
	}
	first := <-results
	for i := 1; i < len(routes); i++ {
		if got := <-results; got != first {
			t.Fatalf("concurrent bindings %s %s", first, got)
		}
	}
	restarted, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if got, code := selectHeader(restarted, http.Header{"Session-Id": []string{"shared"}}); code != 0 || got != first {
		t.Fatalf("restart %s %d", got, code)
	}
}

func TestLegacyUntypedBindingFailsClosed(t *testing.T) {
	root := t.TempDir()
	if err := affinity.New(root).Put("default", "old-id", affinity.Binding{Subscription: "a", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"old-id"}}); code != http.StatusConflict {
		t.Fatalf("legacy identity: %d", code)
	}
}

func TestMaintenanceRevocationImmediatelyExcludesSubscription(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	r := router.New(cfg, reg)
	r.Revoke("a")
	route, _ := r.Resolve("GET", "/default/v1/models")
	s, code := route.Select(context.Background(), nil)
	if code != 0 {
		t.Fatal(code)
	}
	h, _, err := s.Authorization(context.Background())
	if err != nil || h.Get("Chatgpt-Account-Id") != "b" {
		t.Fatalf("selected %v, %v", h, err)
	}
}

type blockedCredential struct {
	fake
	entered, release chan struct{}
}

func (b *blockedCredential) Authorization(context.Context) (http.Header, uint64, error) {
	close(b.entered)
	<-b.release
	return http.Header{"Chatgpt-Account-Id": {"a"}, "Authorization": {"Bearer synthetic"}}, 1, nil
}
func TestStopCredentialsWaitsForExchangeAndPreventsNewOnes(t *testing.T) {
	c := &blockedCredential{fake: fake{"a"}, entered: make(chan struct{}), release: make(chan struct{})}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: c}}}
	r := router.New(cfg, reg)
	route, _ := r.Resolve("GET", "/default/v1/models")
	requestDone := make(chan struct{})
	go func() { _, _ = route.Select(context.Background(), nil); close(requestDone) }()
	<-c.entered
	done := make(chan struct{})
	go func() { r.StopCredentials(); close(done) }()
	select {
	case <-done:
		t.Fatal("credential operation still active")
	default:
	}
	close(c.release)
	<-requestDone
	<-done
	if _, code := route.Select(context.Background(), nil); code != http.StatusServiceUnavailable {
		t.Fatalf("after stop: %d", code)
	}
}

func TestQueuedSelectionReturnsWhileEarlierSelectionIsHeld(t *testing.T) {
	c := &cancellationClient{fake: fake{"a"}, entered: make(chan struct{}, 2)}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: c}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	held, release := context.WithCancel(t.Context())
	defer release()
	first := make(chan int, 1)
	go func() { _, code := route.Select(held, http.Header{"Thread-Id": {"holder"}}); first <- code }()
	select {
	case <-c.entered:
	case <-time.After(time.Second):
		t.Fatal("first selection did not acquire the router")
	}
	queued, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	second := make(chan int, 1)
	go func() { _, code := route.Select(queued, http.Header{"Thread-Id": {"queued"}}); second <- code }()
	select {
	case code := <-second:
		if code != http.StatusServiceUnavailable {
			t.Fatal(code)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled selection waited for the router holder")
	}
	release()
	<-first
	select {
	case <-c.entered:
		t.Fatal("canceled queued request invoked the provider")
	default:
	}
}

func TestSelectionDoesNotWaitForHeldAffinityFileAfterCancellation(t *testing.T) {
	c := &cancellationClient{fake: fake{"a"}, entered: make(chan struct{}, 1)}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: c}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": {"seed"}}); code != 0 {
		t.Fatal(code)
	}
	locks, err := filepath.Glob(filepath.Join(reg.Root, "affinity", "group-*.lock"))
	if err != nil || len(locks) != 1 {
		t.Fatal("expected one persisted affinity lock")
	}
	lock, err := os.OpenFile(locks[0], os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	finished := make(chan int, 1)
	go func() { _, code := route.Select(ctx, http.Header{"Thread-Id": {"queued"}}); finished <- code }()
	select {
	case code := <-finished:
		if code != http.StatusServiceUnavailable {
			t.Fatal(code)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled selection waited for the external affinity lock")
	}
	select {
	case <-c.entered:
		t.Fatal("canceled selection invoked the provider")
	default:
	}
}

type quotaClient struct {
	fake
	used float64
}

func (f *quotaClient) Status(context.Context) (provider.Status, error) {
	return provider.Status{Windows: []provider.Window{{DurationSeconds: 18000, UsedPercent: f.used, ResetsAt: time.Now().Add(time.Hour)}}}, nil
}
func TestQuotaBoundariesAndRecovery(t *testing.T) {
	a := &quotaClient{fake: fake{"a"}}
	b := &quotaClient{fake: fake{"b"}}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: a}, "b": {Client: b}}}
	r := router.New(cfg, reg)
	route, _ := r.Resolve("POST", "/default/v1/responses")
	selectID := func(id string) int {
		_, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{id}})
		return code
	}
	if code := selectID("a"); code != 0 {
		t.Fatal(code)
	}
	if code := selectID("b"); code != 0 {
		t.Fatal(code)
	}
	a.used, b.used = 90, 94
	r = router.New(cfg, reg)
	route, _ = r.Resolve("POST", "/default/v1/responses")
	if code := selectID("a"); code != 0 {
		t.Fatalf("existing: %d", code)
	}
	if code := selectID("new"); code != 429 {
		t.Fatalf("new: %d", code)
	}
	a.used = 95
	r = router.New(cfg, reg)
	route, _ = r.Resolve("POST", "/default/v1/responses")
	if code := selectID("a"); code != 429 {
		t.Fatalf("at rejection: %d", code)
	}
	if code := selectID("b"); code != 0 {
		t.Fatalf("other existing: %d", code)
	}
	a.used = 89
	r = router.New(cfg, reg)
	route, _ = r.Resolve("POST", "/default/v1/responses")
	if code := selectID("a"); code != 0 {
		t.Fatalf("recovered binding: %d", code)
	}
	if code := selectID("new"); code != 0 {
		t.Fatalf("recovered assignment: %d", code)
	}
}

func TestKeyBindingReassignsAfterQuotaRejection(t *testing.T) {
	root := t.TempDir()
	keys := clientkey.Open(root)
	_, secret, err := keys.Create("test", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	makeRoute := func() (proxy.Route, context.Context) {
		r := router.New(cfg, reg)
		req := httptest.NewRequest("POST", "/default/v1/responses", nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		admitted, _ := r.AdmitKey(keys, httptest.NewRecorder(), req)
		if admitted == nil {
			t.Fatal("key not admitted")
		}
		route, code := r.Resolve("POST", "/default/v1/responses")
		if code != 0 {
			t.Fatal(code)
		}
		return route, admitted.Context()
	}
	route, ctx := makeRoute()
	pick := func() proxy.Source {
		source, code := route.Select(ctx, http.Header{})
		if code != 0 {
			t.Fatalf("select: %d", code)
		}
		return source
	}
	account := func(source proxy.Source) string {
		h, _, err := source.Authorization(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return h.Get("Chatgpt-Account-Id")
	}
	first := pick()
	if account(first) != "a" || account(pick()) != "a" {
		t.Fatal("key did not remain bound")
	}
	route, ctx = makeRoute()
	first = pick()
	if account(first) != "a" {
		t.Fatal("binding lost on restart")
	}
	first.(interface{ QuotaRejected(time.Time) }).QuotaRejected(time.Now().Add(time.Hour))
	route, ctx = makeRoute()
	if got := account(pick()); got != "b" {
		t.Fatalf("replacement: %s", got)
	}
	first.(interface{ QuotaRejected(time.Time) }).QuotaRejected(time.Now().Add(time.Hour))
	if got := account(pick()); got != "b" {
		t.Fatalf("late rejection moved current key: %s", got)
	}
	route, ctx = makeRoute()
	if got := account(pick()); got != "b" {
		t.Fatalf("replacement lost on restart: %s", got)
	}
}

type windowsClient struct {
	fake
	windows []provider.Window
}

func (f *windowsClient) Status(context.Context) (provider.Status, error) {
	return provider.Status{Windows: f.windows}, nil
}
func TestQuotaAppliesStrictestWindowOverride(t *testing.T) {
	stop, reject := 20.0, 8.0
	g := config.Group{Subscriptions: []string{"a"}, Quota: config.Quota{Windows: map[string]config.QuotaThresholds{"7d": {StopNew: &stop, Reject: &reject}}}}
	cfg := &config.Config{Groups: map[string]config.Group{"default": g}}
	a := &windowsClient{fake: fake{"a"}, windows: []provider.Window{{DurationSeconds: 18000, UsedPercent: 40}, {DurationSeconds: 604800, UsedPercent: 85}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: a}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"new"}}); code != 429 {
		t.Fatalf("weekly override: %d", code)
	}
	a.windows[1].UsedPercent = 79
	route, _ = router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"existing"}}); code != 0 {
		t.Fatal(code)
	}
	a.windows[1].UsedPercent = 92
	route, _ = router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"existing"}}); code != 429 {
		t.Fatalf("weekly rejection: %d", code)
	}
}
func TestConcurrentKeyAssignmentStaysSticky(t *testing.T) {
	root := t.TempDir()
	keys := clientkey.Open(root)
	_, secret, err := keys.Create("test", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	const n = 20
	results := make(chan string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := router.New(cfg, reg)
			req := httptest.NewRequest("POST", "/default/v1/responses", nil)
			req.Header.Set("Authorization", "Bearer "+secret)
			admitted, _ := r.AdmitKey(keys, httptest.NewRecorder(), req)
			if admitted == nil {
				results <- "denied"
				return
			}
			route, _ := r.Resolve("POST", "/default/v1/responses")
			source, code := route.Select(admitted.Context(), http.Header{})
			if code != 0 {
				results <- "failed"
				return
			}
			h, _, err := source.Authorization(admitted.Context())
			if err != nil {
				results <- "failed"
				return
			}
			results <- h.Get("Chatgpt-Account-Id")
		}()
	}
	wg.Wait()
	close(results)
	first := ""
	for got := range results {
		if first == "" {
			first = got
		}
		if got != first || (got != "a" && got != "b") {
			t.Fatalf("inconsistent assignment: %q, %q", first, got)
		}
	}
}

func TestIdentifiedQuotaRejectionSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	cfg := &config.Config{Groups: map[string]config.Group{"default": {Subscriptions: []string{"a", "b"}}}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	route, _ := router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	h := http.Header{"Thread-Id": []string{"old"}}
	source, code := route.Select(context.Background(), h)
	if code != 0 {
		t.Fatal(code)
	}
	source.(interface{ QuotaRejected(time.Time) }).QuotaRejected(time.Now().Add(time.Hour))
	route, _ = router.New(cfg, reg).Resolve("POST", "/default/v1/responses")
	if _, code := route.Select(context.Background(), h); code != 429 {
		t.Fatalf("identified binding: %d", code)
	}
	other, code := route.Select(context.Background(), http.Header{"Thread-Id": []string{"new"}})
	if code != 0 {
		t.Fatal(code)
	}
	auth, _, err := other.Authorization(context.Background())
	if err != nil || auth.Get("Chatgpt-Account-Id") != "b" {
		t.Fatalf("new binding: %v %v", auth, err)
	}
}
