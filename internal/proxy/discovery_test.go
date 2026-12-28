package proxy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func TestCodexRemoteDiscovery(t *testing.T) {
	if os.Getenv("MAG_TEST_CODEX") != "1" {
		t.Skip("set MAG_TEST_CODEX=1 to run isolated Codex")
	}
	const id = "local-test-model"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" || r.Header.Get("Authorization") != "Bearer synthetic-local" {
			t.Error("wrong route or credential")
		}
		var body struct{ Model string }
		if json.NewDecoder(r.Body).Decode(&body) != nil || body.Model != id {
			t.Error("wrong model")
		}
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
	cfg := &config.Config{Groups: map[string]config.Group{"team": {Upstreams: []string{"gpu"}}}, Upstreams: map[string]config.Upstream{"gpu": {BaseURL: upstream.URL + "/v1", Models: map[string]config.Model{
		id:      {ContextWindow: 262144, Tools: true, ReasoningEfforts: []string{"low", "medium", "high"}, DefaultReasoningEffort: "low"},
		"plain": {ContextWindow: 8192},
	}}}}
	reg := &subscription.Registry{Root: t.TempDir(), UpstreamTokens: map[string]string{"gpu": "synthetic-local"}}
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
	cmd := exec.CommandContext(ctx, "codex", "exec", "--no-subagents", "--skip-git-repo-check", "--color", "never", "synthetic turn")
	cmd.Dir = home
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "MAG_CLIENT_KEY=" + key, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost"}
	out, err := cmd.CombinedOutput()
	cache, readErr := os.ReadFile(filepath.Join(home, "models_cache.json"))
	if err != nil || !strings.Contains(string(out), "MAG_DISCOVERY_OK") || readErr != nil || !strings.Contains(string(cache), id) || !strings.Contains(string(cache), "plain") {
		t.Fatalf("remote discovery: %v, cache: %v, output: %s", err, readErr, strings.ReplaceAll(string(out), key, "[redacted]"))
	}
}
