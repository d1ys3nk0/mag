package cli

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/policy"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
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

func TestShutdownDrainsUpgradedConnections(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprintf("force=%t", force), func(t *testing.T) {
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			releaseSSE := make(chan struct{})
			gate := &requestGate{
				ping: func(context.Context) error { return nil },
				handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/sse" {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprint(w, "data: started\n\n")
						_ = http.NewResponseController(w).Flush()
						select {
						case <-releaseSSE:
							fmt.Fprint(w, "data: finished\n\n")
						case <-r.Context().Done():
						}
						return
					}
					conn, rw, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.Close()
					_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
					_ = rw.Flush()
					_, _ = rw.ReadByte()
				}),
			}
			server := &http.Server{Handler: gate, ConnContext: keyConnContext, BaseContext: func(net.Listener) context.Context {
				return context.WithoutCancel(ctx)
			}}
			done := make(chan error, 1)
			deadline := 2 * time.Second
			go func() { done <- serveUntilStopped(ctx, server, listener, gate, deadline, nil, func() {}, func() {}) }()
			conn, err := net.DialTimeout("tcp", listener.Addr().String(), 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			_, _ = io.WriteString(conn, "GET /stream HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
			reader := bufio.NewReader(conn)
			resp, err := http.ReadResponse(reader, nil)
			if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("upgrade response: %v %v", resp, err)
			}
			resp.Body.Close()
			client := &http.Client{Timeout: time.Second}
			defer client.CloseIdleConnections()
			url := "http://" + listener.Addr().String()
			check := func(path string) int {
				t.Helper()
				response, err := client.Get(url + path)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				_, _ = io.Copy(io.Discard, response.Body)
				return response.StatusCode
			}
			var stream *http.Response
			if !force {
				stream, err = client.Get(url + "/sse")
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Body.Close()
			}
			if status := check("/readyz"); status != http.StatusOK {
				t.Fatalf("ready status = %d", status)
			}
			stop()
			for status := check("/readyz"); status != http.StatusServiceUnavailable; status = check("/readyz") {
				time.Sleep(time.Millisecond)
			}
			if status := check("/new"); status != http.StatusServiceUnavailable {
				t.Fatalf("new request status = %d", status)
			}
			if force {
				if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
					t.Fatalf("upgraded connection still open at deadline: %v", err)
				}
				if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("shutdown: %v", err)
				}
				return
			}
			if _, err := conn.Write([]byte{1}); err != nil {
				t.Fatalf("upgrade closed during drain: %v", err)
			}
			close(releaseSSE)
			body, err := io.ReadAll(stream.Body)
			if err != nil || string(body) != "data: started\n\ndata: finished\n\n" {
				t.Fatalf("drained SSE response: %q, %v", body, err)
			}
			if err := <-done; err != nil {
				t.Fatalf("shutdown: %v", err)
			}
		})
	}
}

func TestReadinessReportsDatabaseFailure(t *testing.T) {
	gate := &requestGate{ping: func(context.Context) error { return errors.New("synthetic database failure") }}
	response := httptest.NewRecorder()
	gate.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusServiceUnavailable || strings.Contains(response.Body.String(), "synthetic") {
		t.Fatalf("readiness response: %d %q", response.Code, response.Body)
	}
}

func TestDrainDeadlineBoundsBlockedCleanup(t *testing.T) {
	release, cleaned := make(chan struct{}), make(chan struct{})
	defer func() { close(release); <-cleaned }()
	err := runWithinDrainDeadline(func(startDrain func(time.Time)) error {
		defer close(cleaned)
		startDrain(time.Now().Add(20 * time.Millisecond))
		<-release
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown returned %v while cleanup was blocked", err)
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
	err := serveUntilStopped(ctx, &http.Server{Handler: gate}, failedListener{}, gate, time.Minute, nil, func() { close(stopped) }, func() {})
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

func TestGatewayEnforcesAppGrantsAndAttributesUsage(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "mag-gateway-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	t.Setenv("MAG_HOME", dir)
	m, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "" {
			t.Error("forwarded client credentials")
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/embeddings":
			_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":7,"total_tokens":7}}`)
		case "/v1/entities":
			_, _ = io.WriteString(w, `{"entities":[]}`)
		default:
			t.Errorf("unexpected upstream path %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer upstream.Close()

	route := config.Service{BaseURL: upstream.URL, Unauthenticated: true, Adapter: "gliner",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/entities"}}}
	group := config.Group{Upstreams: []string{"fixture"}, Services: map[string]config.Service{"entity": route, "hidden-service": route}}
	socket := filepath.Join(dir, "metrics.sock")
	const scrapeToken = "synthetic-scrape-credential"
	t.Setenv("MAG_TEST_GATEWAY_SCRAPE_TOKEN", scrapeToken)
	cfg := &config.Config{
		Server:  config.Server{Host: "127.0.0.1"},
		Metrics: config.Metrics{Listen: "unix://" + socket, BearerTokenEnv: "MAG_TEST_GATEWAY_SCRAPE_TOKEN"},
		Groups:  map[string]config.Group{"apps": group, "people": group},
		Upstreams: map[string]config.Upstream{"fixture": {
			BaseURL: upstream.URL + "/v1", Unauthenticated: true,
			Models: map[string]config.Model{"embed": {Type: "embedding"}, "hidden": {Type: "embedding"}},
		}},
	}
	keys := clientkey.Open(dir)
	grant := clientkey.Grant{Groups: []string{"apps"}, Models: []string{"embed"}, Services: []string{"entity"}}
	old, oldToken, err := keys.CreateScoped("App", grant, false, "")
	if err != nil {
		t.Fatal(err)
	}
	replacement, replacementToken, err := keys.IssueOwned(old.OwnerID, "App", grant)
	if err != nil {
		t.Fatal(err)
	}
	_, emptyToken, err := keys.IssueOwned(old.OwnerID, "Deny all", clientkey.Grant{Groups: grant.Groups, Models: []string{}, Services: []string{}})
	if err != nil {
		t.Fatal(err)
	}

	serviceKey, serviceToken, err := keys.CreateService("Legacy gateway", []string{"apps"}, "")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	address := make(listeningAddress, 1)
	done := make(chan error, 1)
	go func() { done <- runServer(ctx, m, cfg, address, nil) }()
	var base string
	select {
	case base = <-address:
		defer func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()
	case err := <-done:
		cancel()
		t.Fatalf("runServer: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("MAG did not start")
	}
	c := &http.Client{Timeout: 5 * time.Second}
	ready, err := c.Get(base + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	ready.Body.Close()
	if ready.StatusCode != http.StatusOK {
		t.Fatalf("unauthenticated readiness status = %d", ready.StatusCode)
	}
	request := func(c *http.Client, method, url, token, body string, status int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Api-Key", "fixture-client-header")
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != status {
			t.Fatalf("%s %s: %d %q %v", method, url, resp.StatusCode, raw, err)
		}
		return string(raw)
	}
	catalog := request(c, "GET", base+"/apps/v1/models?type=all", oldToken, "", 200)
	if !strings.Contains(catalog, `"id":"embed"`) || strings.Contains(catalog, "hidden") {
		t.Fatalf("unexpected catalog %s", catalog)
	}
	if catalog := request(c, "GET", base+"/apps/v1/models?type=all", emptyToken, "", 200); strings.Contains(catalog, `"id"`) {
		t.Fatalf("empty grant exposed models: %s", catalog)
	}
	request(c, "POST", base+"/apps/v1/embeddings", oldToken, `{"model":"hidden","input":"a"}`, 403)
	request(c, "POST", base+"/apps/v1/embeddings", replacementToken, `{"model":"embed","input":["a","b"]}`, 200)
	request(c, "POST", base+"/apps/entity/v1/entities", oldToken, `{"text":"x"}`, 200)
	request(c, "POST", base+"/apps/entity/v1/entities", replacementToken, `{}`, 200)
	if err := keys.RevokeManaged(old.ID); err != nil {
		t.Fatal(err)
	}
	request(c, "POST", base+"/apps/entity/v1/entities", oldToken, `{}`, 401)
	request(c, "POST", base+"/apps/entity/v1/entities", emptyToken, `{}`, 403)
	request(c, "POST", base+"/apps/hidden-service/v1/entities", replacementToken, `{}`, 403)
	request(c, "POST", base+"/people/entity/v1/entities", replacementToken, `{}`, 401)
	request(c, "POST", base+"/apps/entity/v1/entities", serviceToken, `{"text":"x"}`, 200)
	request(c, "POST", base+"/apps/v1/embeddings", serviceToken, `{"model":"embed","input":"a"}`, 200)
	if n := calls.Load(); n != 5 {
		t.Fatalf("upstream received %d requests, want 5", n)
	}

	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	wants := []string{
		`mag_owner_requests_total{group="apps",identity="direct",model="",operation="entities",outcome="success",owner_id="` + old.OwnerID + `",service="entity",status="200",transport="http"} 2`,
		`mag_key_tokens_total{group="apps",identity="direct",key_alias="App",key_id="` + replacement.ID + `",model="embed",operation="embeddings",outcome="success",owner_id="` + old.OwnerID + `",status="200",token_kind="input",transport="http"} 7`,
		`operation="embeddings",outcome="success",owner_id="` + old.OwnerID + `",status="200",transport="http",unit="texts"} 2`,
		`mag_key_consumption_total{group="apps",identity="direct",key_alias="App",key_id="` + old.ID + `",model="",operation="entities",outcome="success",owner_id="` + old.OwnerID + `",service="entity",status="200",transport="http",unit="texts"} 1`,
		`mag_key_consumption_unknown_total{group="apps",identity="direct",key_alias="App",key_id="` + replacement.ID + `",model="",operation="entities",outcome="success",owner_id="` + old.OwnerID + `",service="entity",status="200",transport="http",unit="texts"} 1`,
		`identity="service",key_alias="Legacy gateway",key_id="` + serviceKey.ID + `",model="",operation="entities",outcome="success",owner_id="` + serviceKey.OwnerID + `"`,
		`identity="service",key_alias="Legacy gateway",key_id="` + serviceKey.ID + `",model="embed",operation="embeddings",outcome="success",owner_id="` + serviceKey.OwnerID + `"`,
		`mag_service_jobs_scrape_success 1`,
	}
	// Response bytes may reach the client before the handler records its metrics.
	scrapeClient := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	deadline := time.Now().Add(5 * time.Second)
	for {
		scrape := request(scrapeClient, "GET", "http://unix/metrics", scrapeToken, "", 200)
		var missing []string
		for _, want := range wants {
			if !strings.Contains(scrape, want) {
				missing = append(missing, want)
			}
		}
		if len(missing) == 0 {
			break
		}
		if time.Now().After(deadline) {
			for _, want := range missing {
				t.Errorf("missing scrape sample %s", want)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}
