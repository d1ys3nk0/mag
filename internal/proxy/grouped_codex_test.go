package proxy_test

import (
	"compress/gzip"
	"context"
	"fmt"
	"github.com/klauspost/compress/zstd"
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

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/policy"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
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
	if (method != http.MethodPost && !(method == http.MethodGet && path == "/v1/responses")) || (path != "/v1/responses" && path != "/v1/responses/compact") {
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
	if os.Getenv("MAG_TEST_CODEX") != "1" {
		t.Skip("set MAG_TEST_CODEX=1 to run isolated Codex")
	}
	codex, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("codex executable unavailable")
	}
	for _, rule := range []struct{ name, yaml string }{{"only", "only:\n  - regex: 'gpt-5\\.3-.*'\n"}, {"deny", "deny:\n  - regex: 'forbidden-.*'\n"}} {
		t.Run(rule.name, func(t *testing.T) {
			var mu sync.Mutex
			var observed []groupedObservation
			var sawToolOutput, sawReasoning, sawSummary, sawCompaction bool
			cancelStarted := make(chan struct{}, 1)
			cancelEnded := make(chan struct{}, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer synthetic" {
					t.Error("unexpected authorization")
				}
				mu.Lock()
				observed = append(observed, groupedObservation{r.URL.Path, r.Header.Get("thread-id"), r.Header.Get("session-id")})
				index := len(observed)
				mu.Unlock()
				var reader io.Reader = r.Body
				switch r.Header.Get("Content-Encoding") {
				case "gzip":
					gz, err := gzip.NewReader(reader)
					if err != nil {
						t.Error(err)
						return
					}
					defer gz.Close()
					reader = gz
				case "zstd":
					z, err := zstd.NewReader(reader)
					if err != nil {
						t.Error(err)
						return
					}
					defer z.Close()
					reader = z
				}
				body, _ := io.ReadAll(reader)
				if strings.Contains(string(body), "MAG_CANCEL_REQUEST") {
					cancelStarted <- struct{}{}
					<-r.Context().Done()
					cancelEnded <- struct{}{}
					return
				}
				if index == 3 && strings.Contains(strings.ToLower(string(body)), "summar") {
					mu.Lock()
					sawCompaction = true
					mu.Unlock()
				}
				if strings.Contains(string(body), "MAG_COMPACT_SUMMARY") {
					mu.Lock()
					sawSummary = true
					mu.Unlock()
				}
				if strings.Contains(string(body), "rs_test") && strings.Contains(string(body), "reasoning") {
					mu.Lock()
					sawReasoning = true
					mu.Unlock()
				}
				if strings.Contains(string(body), "MAG_TOOL_OK") && strings.Contains(string(body), "function_call_output") {
					mu.Lock()
					sawToolOutput = true
					mu.Unlock()
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_test\",\"status\":\"in_progress\",\"output\":[]}}\n\n")
				if index == 1 {
					fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"rs_test\",\"type\":\"reasoning\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Synthetic reasoning\"}]}}\n\n")
					fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"id\":\"fc_test\",\"type\":\"function_call\",\"name\":\"exec_command\",\"call_id\":\"call_test\",\"arguments\":\"{\\\"cmd\\\":\\\"printf MAG_TOOL_OK\\\"}\",\"status\":\"completed\"}}\n\n")
					fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
					return
				}
				if index == 3 {
					fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_summary\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"MAG_COMPACT_SUMMARY\",\"annotations\":[]}]}}\n\n")
					fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_summary\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
					return
				}
				fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"MAG_GROUP_OK\",\"annotations\":[]}]}}\n\n")
				fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1000,\"output_tokens\":1,\"total_tokens\":1001}}}\n\n")
			}))
			defer upstream.Close()
			u, _ := url.Parse(upstream.URL)
			var models policy.ModelPolicy
			if err := yaml.Unmarshal([]byte(rule.yaml), &models); err != nil {
				t.Fatal(err)
			}
			cfg := &config.Config{Groups: map[string]config.Group{"team": {Subscriptions: []string{"a", "b"}, Models: &models}}}
			reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &syntheticClient{u}}, "b": {Client: &syntheticClient{u}}}}
			server, secret := newScopedCodexServer(t, cfg, reg)
			defer server.Close()
			home := t.TempDir()
			conf := fmt.Sprintf("model_auto_compact_token_limit = 100\nmodel_context_window = 10000\nmodel_provider = \"mag\"\nmodel = \"gpt-5.3-codex\"\n[model_providers.mag]\nname = \"MAG\"\nbase_url = %q\nenv_key = \"MAG_CLIENT_KEY\"\nwire_api = \"responses\"\nrequires_openai_auth = false\nsupports_websockets = false\n", server.URL+"/team/v1")
			if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(conf), 0600); err != nil {
				t.Fatal(err)
			}
			env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "MAG_CLIENT_KEY=" + secret, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost", "http_proxy=http://127.0.0.1:1", "https_proxy=http://127.0.0.1:1", "all_proxy=http://127.0.0.1:1", "no_proxy=127.0.0.1,localhost"}
			run := func(args ...string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, codex, args...)
				cmd.Dir = home
				cmd.Env = env
				out, err := cmd.CombinedOutput()
				if err != nil || !strings.Contains(string(out), "MAG_GROUP_OK") {
					t.Fatalf("codex: %v\n%s", err, out)
				}
			}
			run("exec", "--no-subagents", "--skip-git-repo-check", "--color", "never", "first synthetic turn")
			run("exec", "resume", "--last", "--skip-git-repo-check", "continuation")
			mu.Lock()
			if len(observed) != 4 || !sawToolOutput || !sawReasoning || !sawSummary || !sawCompaction {
				t.Fatalf("expected tool continuation and resume, got %d requests, tool output=%t reasoning=%t summary=%t compaction=%t", len(observed), sawToolOutput, sawReasoning, sawSummary, sawCompaction)
			}
			if observed[0].thread == "" || observed[0].thread != observed[1].thread || observed[0].thread != observed[2].thread || observed[0].thread != observed[3].thread {
				t.Fatalf("thread id missing or changed across resume")
			}
			if observed[0].session == "" || observed[1].session == "" || observed[2].session == "" {
				t.Fatal("session id missing")
			}
			t.Logf("all requests used the same thread id; session id stable=%t", observed[0].session == observed[1].session && observed[0].session == observed[2].session && observed[0].session == observed[3].session)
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
				req.Header.Set("Authorization", "Bearer "+secret)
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
			if len(observed) != 5 || observed[4].path != "/responses/compact" {
				t.Fatalf("direct compact did not reach upstream or denied request was forwarded")
			}
			mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, codex, "exec", "--ephemeral", "--no-subagents", "--skip-git-repo-check", "MAG_CANCEL_REQUEST")
			cmd.Dir = home
			cmd.Env = env
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-cancelStarted:
			case <-ctx.Done():
				t.Fatal("cancellation request did not reach upstream")
			}
			cancel()
			_ = cmd.Wait()
			select {
			case <-cancelEnded:
			case <-time.After(5 * time.Second):
				t.Fatal("upstream request was not canceled")
			}
			mu.Lock()
			count := len(observed)
			mu.Unlock()
			if count != 6 {
				t.Fatalf("unexpected cancellation replay: %d requests", count)
			}
		})
	}
}

func TestCodexGroupedWebSocket(t *testing.T) {
	if os.Getenv("MAG_TEST_CODEX") != "1" || os.Getenv("MAG_TEST_CODEX_WEBSOCKET") != "1" {
		t.Skip("set both MAG_TEST_CODEX and MAG_TEST_CODEX_WEBSOCKET")
	}
	codex, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("codex executable unavailable")
	}
	received := make(chan groupedObservation, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "expected native WebSocket upgrade", http.StatusBadRequest)
			return
		}
		select {
		case received <- groupedObservation{r.URL.Path, r.Header.Get("thread-id"), r.Header.Get("session-id")}:
		default:
		}
		serveSyntheticWebSocket(t, w, r)
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	var models policy.ModelPolicy
	if err := yaml.Unmarshal([]byte("only:\n  - regex: 'gpt-5\\.3-.*'\n"), &models); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Groups: map[string]config.Group{"team": {Subscriptions: []string{"a", "b"}, Models: &models}}}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{"a": {Client: &syntheticClient{u}}, "b": {Client: &syntheticClient{u}}}}
	server, secret := newScopedCodexServer(t, cfg, reg)
	defer server.Close()
	home := t.TempDir()
	conf := fmt.Sprintf("model_provider = \"mag\"\nmodel = \"gpt-5.3-codex\"\n[model_providers.mag]\nname = \"MAG\"\nbase_url = %q\nenv_key = \"MAG_CLIENT_KEY\"\nwire_api = \"responses\"\nrequires_openai_auth = false\nsupports_websockets = true\n", server.URL+"/team/v1")
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(conf), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, codex, "exec", "--ephemeral", "--no-subagents", "--skip-git-repo-check", "synthetic turn")
	cmd.Dir = home
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "MAG_CLIENT_KEY=" + secret, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost", "http_proxy=http://127.0.0.1:1", "https_proxy=http://127.0.0.1:1", "all_proxy=http://127.0.0.1:1", "no_proxy=127.0.0.1,localhost"}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "MAG_SMOKE_OK") {
		t.Fatalf("codex: %v\n%s", err, out)
	}
	select {
	case got := <-received:
		if got.path != "/responses" || got.thread == "" || got.session == "" {
			t.Fatal("missing route or affinity headers")
		}
	default:
		t.Fatal("no upstream WebSocket request")
	}
}

func newScopedCodexServer(t *testing.T, cfg *config.Config, reg *subscription.Registry) (*httptest.Server, string) {
	t.Helper()
	keys := clientkey.Open(reg.Root)
	_, secret, err := keys.Create("Isolated Codex", []string{"team"})
	if err != nil {
		t.Fatal(err)
	}
	routes := router.New(cfg, reg)
	return httptest.NewServer(routes.RequireKey(keys, proxy.NewRouter(routes.Resolve, ""))), secret
}
