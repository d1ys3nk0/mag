package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/history"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

type listeningAddress chan string

func (a listeningAddress) Write(p []byte) (int, error) {
	if value, ok := strings.CutPrefix(string(p), "Listening at http://"); ok {
		address, _, _ := strings.Cut(value, "/")
		a <- "http://" + address
	}
	return len(p), nil
}

func TestMonitoringRunPersistsSessionAndSeparatesCredentials(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "mag-monitor-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	t.Setenv("MAG_HOME", dir)
	adminToken := strings.Repeat("a", 26)
	scrapeToken := strings.Repeat("b", 26)
	t.Setenv("MAG_TEST_ADMIN_TOKEN", adminToken)
	t.Setenv("MAG_TEST_SCRAPE_TOKEN", scrapeToken)
	manager, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	key, keyToken, err := clientkey.Open(dir).Create("Fixture", []string{"fixture"})
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "bad fixture request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Model {
		case "complete":
			_, _ = io.WriteString(w, `{"usage":{"input_tokens":26,"output_tokens":5,"input_tokens_details":{"cached_tokens":6}}}`)
		case "partial":
			_, _ = io.WriteString(w, `{"usage":{"output_tokens":3}}`)
		default:
			t.Error("unexpected model")
		}
	}))
	defer upstream.Close()

	socket := filepath.Join(dir, "metrics.sock")
	cfg := &config.Config{
		Server:     config.Server{Host: "127.0.0.1"},
		Metrics:    config.Metrics{Listen: "unix://" + socket, BearerTokenEnv: "MAG_TEST_SCRAPE_TOKEN"},
		Monitoring: &config.Monitoring{AdminTokenEnv: "MAG_TEST_ADMIN_TOKEN"},
		Groups:     map[string]config.Group{"fixture": {Upstreams: []string{"synthetic"}, Strategy: "round-robin"}},
		Upstreams: map[string]config.Upstream{"synthetic": {BaseURL: upstream.URL + "/v1", Unauthenticated: true, Models: map[string]config.Model{
			"complete": {ContextWindow: 100}, "partial": {ContextWindow: 100},
		}}},
	}
	metricsTransport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}, DisableKeepAlives: true}
	admin := &http.Client{Transport: metricsTransport, Timeout: 5 * time.Second}
	client := &http.Client{Timeout: 5 * time.Second}
	start := func() (string, func()) {
		t.Helper()
		address := make(listeningAddress, 1)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- runServer(ctx, manager, cfg, address, nil) }()
		select {
		case base := <-address:
			return base, func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
		case err := <-done:
			cancel()
			t.Fatalf("runServer: %v", err)
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("MAG did not start")
		}
		return "", func() {}
	}
	request := func(c *http.Client, method, address, token, body, thread string, status int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, address, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if thread != "" {
			req.Header.Set("Thread-Id", thread)
			req.Header.Set("X-Mag-Session-Title", "A test chat")
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != status {
			t.Fatalf("%s %s: got status %d, want %d, body %s, error %v", method, address, resp.StatusCode, status, data, err)
		}
		return string(data)
	}
	base, stop := start()
	func() {
		defer stop()
		for _, model := range []string{"complete", "partial"} {
			body := fmt.Sprintf(`{"model":%q,"input":"fixture-confidential-prompt"}`, model)
			request(client, "POST", base+"/fixture/v1/responses", keyToken, body, "fixture-thread", 200)
		}
		request(client, "POST", base+"/fixture/v1/responses", keyToken, `{"model":"complete"}`, "", 200)
		request(client, "GET", base+"/admin/sessions", adminToken, "", "", 404)
		request(admin, "GET", "http://unix/admin/sessions", keyToken, "", "", 401)
		request(admin, "GET", "http://unix/admin/sessions", scrapeToken, "", "", 401)
		request(admin, "GET", "http://unix/metrics", adminToken, "", "", 401)
	}()
	_, stop = start()
	defer stop()
	pageJSON := request(admin, "GET", "http://unix/admin/sessions?model=partial&sort=first_input", adminToken, "", "", 200)
	var page history.Page
	if err := json.Unmarshal([]byte(pageJSON), &page); err != nil || page.Total != 1 || len(page.Sessions) != 1 {
		t.Fatalf("expected one persisted session: %s (%v)", pageJSON, err)
	}
	session := page.Sessions[0]
	if session.KeyID != key.ID || session.Title != "A test chat" || session.FirstInput == nil ||
		*session.FirstInput != 26 || session.TotalTokens != 34 || session.Usage["cached_input_tokens"] != 6 ||
		session.ModelUsage["partial"]["output_tokens"] != 3 || session.MissingUsage != 1 || session.UsageComplete {
		t.Fatalf("wrong persisted session: %s", pageJSON)
	}
	if empty := request(admin, "GET", "http://unix/admin/sessions/", adminToken, "", "", 200); strings.TrimSpace(empty) != "{}" {
		t.Fatalf("unexpected unselected session response: %s", empty)
	}
	detail := request(admin, "GET", "http://unix/admin/sessions/"+session.ID, adminToken, "", "", 200)
	scrape := request(admin, "GET", "http://unix/metrics", scrapeToken, "", "", 200)
	for _, want := range []string{
		`mag_key_sessions_total{key_alias="Fixture",key_id="` + key.ID + `"} 1`,
		`mag_key_unattributed_requests_total{key_alias="Fixture",key_id="` + key.ID + `",model="complete"} 1`,
		`mag_key_unattributed_tokens_total{key_alias="Fixture",key_id="` + key.ID + `",model="complete",token_kind="input"} 26`,
	} {
		if !strings.Contains(scrape, want) {
			t.Errorf("missing sample: %s", want)
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "mag.db"))
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"list": pageJSON, "detail": detail, "metrics": scrape, "SQLite": string(raw)} {
		if strings.Contains(data, "fixture-confidential-prompt") || strings.Contains(data, "fixture-thread") {
			t.Errorf("%s exposed request text or raw thread ID", name)
		}
	}
	if strings.Contains(scrape, session.ID) || strings.Contains(scrape, session.Title) {
		t.Error("scrape exposed session identifiers or titles")
	}
}
