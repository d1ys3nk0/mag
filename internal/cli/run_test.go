package cli

import (
	"bytes"
	"context"
	"errors"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/policy"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCredentialEventsAreSanitizedAndRetriesRateLimited(t *testing.T) {
	var out bytes.Buffer
	log := newCredentialReporter(&out, func(string) {})
	log.report("main", provider.CredentialEvent{Kind: provider.CredentialRetry, Delay: time.Second})
	log.report("main", provider.CredentialEvent{Kind: provider.CredentialRetry, Delay: time.Second})
	log.report("main", provider.CredentialEvent{Kind: "secret-token", Delay: time.Second})
	log.report("main", provider.CredentialEvent{Kind: provider.CredentialRevoked})
	if strings.Count(out.String(), "retry") != 1 || strings.Contains(out.String(), "secret-token") || !strings.Contains(out.String(), "revoked") {
		t.Fatal(out.String())
	}
}

func TestHandlerDrainWaitsForActiveRequests(t *testing.T) {
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	gate := &requestGate{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { close(entered); <-release })}
	go gate.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	<-entered
	go func() { _ = gate.drain(context.Background()); close(done) }()
	select {
	case <-done:
		t.Fatal("drain returned during request")
	default:
	}
	close(release)
	<-done
}

func TestHandlerDrainHonorsDeadline(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	gate := &requestGate{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { close(entered); <-release })}
	go gate.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	defer close(release)
	if err := gate.drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain: %v", err)
	}
}

type failedListener struct{}

func (failedListener) Accept() (net.Conn, error) { return nil, errors.New("synthetic accept failure") }
func (failedListener) Close() error              { return nil }
func (failedListener) Addr() net.Addr            { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }
func TestServeErrorCancelsServerWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	gate := &requestGate{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})}
	err := serveUntilStopped(ctx, &http.Server{Handler: gate}, failedListener{}, gate, func() { close(stopped) }, func() {})
	if err == nil || !strings.Contains(err.Error(), "synthetic accept failure") {
		t.Fatalf("serve: %v", err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("server work not canceled")
	}
}

func TestMetricsUnixSocketRequiresTokenAndServesPrivately(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "mag-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "metrics.sock")
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("012345678901234567890123"), 0600); err != nil {
		t.Fatal(err)
	}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{}}
	routes := router.New(&config.Config{Subscriptions: map[string]config.Subscription{"work": {}}, Groups: map[string]config.Group{"team": {Subscriptions: []string{"work"}}}}, reg)
	store, err := metrics.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Record(metrics.Event{Identity: metrics.Identity{KeyID: "test"}, Group: "team", Subscription: "work", Usage: map[string]uint64{"input": 7}}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Metrics{Listen: "unix://" + path}
	if stop, err := serveMetrics(context.Background(), cfg, reg, store, nil, routes.WriteSubscriptionMetrics); err == nil {
		stop()
		t.Fatal("missing token accepted")
	}
	cfg.BearerTokenFile = tokenPath
	stop, err := serveMetrics(context.Background(), cfg, reg, store, nil, routes.WriteSubscriptionMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("socket permissions: %v %v", info, err)
	}
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}}
	req, _ := http.NewRequest("GET", "http://unix/metrics", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status: %d", resp.StatusCode)
	}
	req.Header.Set("Authorization", "Bearer 012345678901234567890123")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`mag_subscription_requests_total{group="team",subscription="work"} 1`, `mag_subscription_tokens_total{group="team",subscription="work",token_kind="input"} 7`, `mag_subscription_quota_policy_percent{group="team",window="default",threshold="stop_new"} 10`, `mag_subscription_eligible{group="team",subscription="work",scope="new"} 0`} {
		if !strings.Contains(string(body), want) {
			t.Errorf("missing %q in scrape: %s", want, body)
		}
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("authenticated status: %d", resp.StatusCode)
	}
	if duplicate, err := serveMetrics(context.Background(), cfg, reg, store, nil, nil); err == nil {
		duplicate()
		t.Fatal("active socket replaced")
	}
}

func TestMetricsUnixSocketRecoversStaleAndPreservesFiles(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "mag-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "metrics.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	l, cleanup, err := listenMetrics("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	cleanup()
	if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if l, cleanup, err := listenMetrics("unix", path); err == nil {
		l.Close()
		cleanup()
		t.Fatal("regular file replaced")
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != "keep" {
		t.Fatalf("file changed: %q, %v", b, err)
	}
}

func TestMetricsEnvironmentToken(t *testing.T) {
	t.Setenv("MAG_TEST_METRICS_TOKEN", "012345678901234567890123")
	dir, err := os.MkdirTemp("/tmp", "mag-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	cfg := config.Metrics{
		Listen:         "unix://" + filepath.Join(dir, "metrics.sock"),
		BearerTokenEnv: "MAG_TEST_METRICS_TOKEN",
	}
	reg := &subscription.Registry{}
	store, err := metrics.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stop, err := serveMetrics(t.Context(), cfg, reg, store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if stop != nil {
			stop()
		}
	})
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, "metrics.sock"))
	}}}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://unix/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("MAG_TEST_METRICS_TOKEN"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics rejected the environment bearer token: HTTP %d", resp.StatusCode)
	}
	stop()
	stop = nil
	t.Setenv("MAG_TEST_METRICS_TOKEN", "")
	if _, err := serveMetrics(t.Context(), cfg, reg, store, nil, nil); err == nil {
		t.Fatal("accepted empty environment token")
	}
}

func TestMixedGroupReadinessRequiresEligibleProvider(t *testing.T) {
	upstreams := map[string]config.Upstream{"inference": {Models: map[string]config.Model{"qwen": {}}}}
	chatGPTReady := map[string]bool{"chatgpt": true}
	for _, tc := range []struct {
		name                             string
		models                           []policy.ModelPattern
		localReady                       bool
		wantReady                        bool
		wantSubscriptions, wantUpstreams int
	}{
		{
			name:   "unavailable local model only",
			models: []policy.ModelPattern{{Literal: "qwen"}},
		},
		{
			name:              "available GPT model only",
			models:            []policy.ModelPattern{{Literal: "gpt"}},
			localReady:        true,
			wantReady:         true,
			wantSubscriptions: 1,
		},
		{
			name:              "both models permitted",
			models:            []policy.ModelPattern{{Literal: "gpt"}, {Literal: "qwen"}},
			localReady:        true,
			wantReady:         true,
			wantSubscriptions: 1,
			wantUpstreams:     1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := config.Group{
				Subscriptions: []string{"chatgpt"},
				Upstreams:     []string{"inference"},
				Models:        &policy.ModelPolicy{Only: tc.models},
			}
			report := statusForGroup("codex", group, upstreams, chatGPTReady, map[string]bool{"inference": tc.localReady})
			if report.Ready != tc.wantReady || report.ReadySubscriptions != tc.wantSubscriptions || report.ReadyUpstreams != tc.wantUpstreams {
				t.Fatalf("unexpected readiness: %+v", report)
			}
		})
	}
}
