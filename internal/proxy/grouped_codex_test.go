package proxy_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/d1ys3nk0/stp/internal/config"
	"github.com/d1ys3nk0/stp/internal/policy"
	"github.com/d1ys3nk0/stp/internal/provider"
	"github.com/d1ys3nk0/stp/internal/proxy"
	"github.com/d1ys3nk0/stp/internal/router"
	"github.com/d1ys3nk0/stp/internal/subscription"
	"go.yaml.in/yaml/v3"
)

type syntheticClient struct{ upstream *url.URL }

func (*syntheticClient) Login(context.Context, string, string) error { return nil }
func (*syntheticClient) Status(context.Context) (provider.Status, error) {
	return provider.Status{}, nil
}
func (*syntheticClient) ReadStatus(context.Context) (provider.Status, error) {
	return provider.Status{}, nil
}
func (s *syntheticClient) Target(method, path string) (*url.URL, int) {
	if method != http.MethodPost || (path != "/v1/responses" && path != "/v1/responses/compact") {
		return nil, http.StatusNotFound
	}
	u := *s.upstream
	u.Path = strings.TrimPrefix(path, "/v1")
	return &u, 0
}
func (*syntheticClient) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer synthetic"}, "Chatgpt-Account-Id": {"synthetic-account"}}, 1, nil
}
func (*syntheticClient) Invalidate(uint64) {}

type groupedObservation struct{ path, thread, session string }

func TestCodexGroupedRouterResume(t *testing.T) {
	if os.Getenv("STP_TEST_CODEX") != "1" {
		t.Skip("set STP_TEST_CODEX=1 to run isolated Codex")
	}
	codex, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("codex executable unavailable")
	}
	for _, rule := range []struct{ name, yaml string }{{"only", "only:\n  - regex: 'gpt-5\\.3-.*'\n"}, {"deny", "deny:\n  - regex: 'forbidden-.*'\n"}} {
		t.Run(rule.name, func(t *testing.T) {
			var mu sync.Mutex
			var observed []groupedObservation
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer synthetic" {
					t.Error("unexpected authorization")
				}
				mu.Lock()
				observed = append(observed, groupedObservation{r.URL.Path, r.Header.Get("thread-id"), r.Header.Get("session-id")})
				mu.Unlock()
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_test\",\"status\":\"in_progress\",\"output\":[]}}\n\n")
				fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"STP_GROUP_OK\",\"annotations\":[]}]}}\n\n")
				fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
			}))
			defer upstream.Close()
			u, _ := url.Parse(upstream.URL)
			var models policy.ModelPolicy
			if err := yaml.Unmarshal([]byte(rule.yaml), &models); err != nil {
				t.Fatal(err)
			}
			cfg := &config.Config{Groups: map[string]config.Group{"team": {Subscriptions: []string{"a", "b"}, Models: &models}}}
			reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &syntheticClient{u}}, "b": {Client: &syntheticClient{u}}}}
			server := httptest.NewServer(proxy.NewRouter(router.New(cfg, reg).Resolve, ""))
			defer server.Close()
			home := t.TempDir()
			conf := fmt.Sprintf("model_provider = \"stp\"\nmodel = \"gpt-5.3-codex\"\n[model_providers.stp]\nname = \"STP\"\nbase_url = %q\nwire_api = \"responses\"\nrequires_openai_auth = false\nsupports_websockets = false\n", server.URL+"/team/v1")
			if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(conf), 0600); err != nil {
				t.Fatal(err)
			}
			run := func(args ...string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, codex, args...)
				cmd.Dir = home
				cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost", "http_proxy=http://127.0.0.1:1", "https_proxy=http://127.0.0.1:1", "all_proxy=http://127.0.0.1:1", "no_proxy=127.0.0.1,localhost"}
				out, err := cmd.CombinedOutput()
				if err != nil || !strings.Contains(string(out), "STP_GROUP_OK") {
					t.Fatalf("codex: %v\n%s", err, out)
				}
			}
			run("exec", "--no-subagents", "--skip-git-repo-check", "--color", "never", "first synthetic turn")
			run("exec", "resume", "--last", "--skip-git-repo-check", "continuation")
			mu.Lock()
			if len(observed) != 2 {
				t.Fatalf("expected two requests, got %d", len(observed))
			}
			if observed[0].thread == "" || observed[0].thread != observed[1].thread {
				t.Fatalf("thread id missing or changed across resume")
			}
			if observed[0].session == "" || observed[1].session == "" {
				t.Fatal("session id missing")
			}
			t.Logf("both requests used the same thread id; session id stable=%t", observed[0].session == observed[1].session)
			mu.Unlock()
			for _, tc := range []struct {
				path, body string
				status     int
			}{
				{"/team/v1/responses/compact", `{"model":"gpt-5.3-codex"}`, 200},
				{"/team/v1/responses", `{"model":"forbidden-model"}`, 403},
			} {
				req, _ := http.NewRequest("POST", server.URL+tc.path, strings.NewReader(tc.body))
				req.Header.Set("Thread-Id", "synthetic-direct")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != tc.status {
					t.Fatalf("%s status %d", tc.path, resp.StatusCode)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if len(observed) != 3 || observed[2].path != "/responses/compact" {
				t.Fatalf("direct compact did not reach upstream or denied request was forwarded")
			}
		})
	}
}
