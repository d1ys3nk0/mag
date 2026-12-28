package proxy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/policy"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

type catalogClient struct{ syntheticClient }

func (c *catalogClient) Target(method, path string) (*url.URL, int) {
	if path == "/v1/models" {
		return c.upstream.JoinPath("models"), 0
	}
	return c.syntheticClient.Target(method, path)
}

func TestCodexRemoteDiscovery(t *testing.T) {
	if os.Getenv("MAG_TEST_CODEX") != "1" {
		t.Skip("set MAG_TEST_CODEX=1 to run isolated Codex")
	}
	const id = "qwen4-35b-a3b-unbound-mxfp8-ple-q8_0"
	const second = "muse-glimmer-1.5-30b-mxfp8"
	cloud := []string{"gpt-6.3-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6-luna"}
	type turn struct {
		model, thread string
		history       bool
	}
	turns := make(chan turn, 16)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/models" {
			if r.Header.Get("Authorization") != "Bearer synthetic" {
				t.Error("wrong discovery authorization")
			}
			var entries []map[string]string
			for _, slug := range cloud {
				entries = append(entries, map[string]string{"id": slug})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": entries})
			return
		}
		var body struct {
			Model string
			Input json.RawMessage
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			t.Error("invalid Responses input")
			http.Error(w, "invalid", 400)
			return
		}
		path, key := "/v1/responses", "Bearer synthetic-local"
		if slices.Contains(cloud, body.Model) {
			path, key = "/responses", "Bearer synthetic"
		}
		if r.URL.Path != path || r.Header.Get("Authorization") != key {
			t.Error("wrong route or credential")
		}
		turns <- turn{body.Model, r.Header.Get("Thread-Id"), strings.Contains(string(body.Input), "MAG_DISCOVERY_OK")}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `event: response.created
data: {"type":"response.created","response":{"id":"resp_test","status":"in_progress","output":[]}}

event: response.output_item.done
data: {"type":"response.output_item.done","output_index":0,"item":{"id":"msg_test","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"MAG_DISCOVERY_OK","annotations":[]}]}}

event: response.completed
data: {"type":"response.completed","response":{"id":"resp_test","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}

`)
	}))
	defer upstream.Close()
	allowed := &policy.ModelPolicy{}
	want := append(slices.Clone(cloud), id, second)
	for _, slug := range want {
		allowed.Only = append(allowed.Only, policy.ModelPattern{Literal: slug})
	}
	cfg := &config.Config{
		Groups: map[string]config.Group{"team": {Subscriptions: []string{"work"}, Upstreams: []string{"gpu"}, Models: allowed}},
		Upstreams: map[string]config.Upstream{"gpu": {BaseURL: upstream.URL + "/v1", Models: map[string]config.Model{
			id:     {ContextWindow: 262144, Tools: true, ReasoningEfforts: []string{"low", "medium", "high"}, DefaultReasoningEffort: "low"},
			second: {ContextWindow: 262144},
		}}},
	}
	base, _ := url.Parse(upstream.URL)
	reg := &subscription.Registry{
		Root: t.TempDir(), UpstreamTokens: map[string]string{"gpu": "synthetic-local"},
		Subscriptions: map[string]*subscription.Subscription{"work": {Client: &catalogClient{syntheticClient{base}}}},
	}
	server, key := newScopedCodexServer(t, cfg, reg)
	defer server.Close()
	home := t.TempDir()
	conf := fmt.Sprintf(`model_provider="mag"
model=%q
[model_providers.mag]
name="MAG"
base_url=%q
model_catalog_url=%q
wire_api="responses"
env_key="MAG_CLIENT_KEY"
supports_websockets=false
requires_openai_auth=false
[features]
api_key_model_discovery=true
`, id, server.URL+"/team/v1", server.URL+"/team/v1/models")
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(conf), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "MAG_CLIENT_KEY=" + key, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost"}
	var thread string
	for i, slug := range []string{cloud[0], id, second, cloud[0]} {
		args := []string{"exec", "--no-subagents", "--skip-git-repo-check", "--color", "never", "-m", slug, "synthetic turn"}
		if i > 0 {
			args = []string{"exec", "resume", "--last", "--skip-git-repo-check", "-m", slug, "continue"}
		}
		cmd := exec.CommandContext(ctx, "codex", args...)
		cmd.Dir = home
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "MAG_DISCOVERY_OK") || len(turns) != 1 {
			t.Fatalf("turn %d: %v, output: %s", i, err, strings.ReplaceAll(string(out), key, "[redacted]"))
		}
		got := <-turns
		if i == 0 {
			thread = got.thread
		}
		if got.model != slug || thread == "" || got.thread != thread || i > 0 && !got.history {
			t.Fatalf("turn %d lost model, identity or history: %s, same thread=%v, history=%v", i, got.model, got.thread == thread, got.history)
		}
	}
	cache, err := os.ReadFile(filepath.Join(home, "models_cache.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result struct{ Models []struct{ Slug string } }
	if err := json.Unmarshal(cache, &result); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, entry := range result.Models {
		got = append(got, entry.Slug)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("cached catalog %v, want %v", got, want)
	}
}
