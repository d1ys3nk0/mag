package proxy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

type openCodeFixtureClient struct{ syntheticClient }

func (s *openCodeFixtureClient) Target(method, path string) (*url.URL, int) {
	if method == http.MethodGet && path == "/v1/models" {
		target := *s.upstream
		target.Path = "/models"
		return &target, 0
	}
	return s.syntheticClient.Target(method, path)
}

func TestOpenCodeGroupedToolTurn(t *testing.T) {
	if os.Getenv("MAG_TEST_OPENCODE") != "1" {
		t.Skip("set MAG_TEST_OPENCODE=1 to run isolated OpenCode v2")
	}
	opencode, err := exec.LookPath("opencode")
	if err != nil {
		t.Fatal(err)
	}
	var discovery, turns atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic" {
			t.Error("missing subscription authorization")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/models" {
			discovery.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"models":[{"slug":"fixture-code"}]}`)
			return
		}
		payload, err := io.ReadAll(r.Body)
		if err != nil || r.URL.Path != "/responses" {
			t.Errorf("unexpected inference request: %s (%v)", r.URL.Path, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		emit := func(event string) { fmt.Fprintf(w, "data: %s\n\n", event) }
		emit(`{"type":"response.created","response":{"id":"resp_fixture","model":"fixture-code","created_at":1}}`)
		if strings.Contains(string(payload), "You name conversations") {
			emit(`{"type":"response.output_text.delta","delta":"Read fixture"}`)
			emit(`{"type":"response.completed","response":{"id":"resp_fixture","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}}`)
			return
		}
		switch turns.Add(1) {
		case 1:
			if !strings.Contains(string(payload), `"name":"read"`) || !strings.Contains(string(payload), `"max_output_tokens":`) {
				t.Error("OpenCode tool request lost the read tool or output-token limit")
			}
			emit(`{"type":"response.output_item.added","output_index":0,"item":{"id":"fc_fixture","type":"function_call","call_id":"call_fixture","name":"read","arguments":""}}`)
			emit(`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"path\":\"fixture.txt\"}"}`)
			emit(`{"type":"response.completed","response":{"id":"resp_fixture","status":"completed","output":[{"type":"function_call","call_id":"call_fixture","name":"read","arguments":"{\"path\":\"fixture.txt\"}"}],"usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15}}}`)
		case 2:
			if !strings.Contains(string(payload), `"type":"function_call_output"`) || !strings.Contains(string(payload), "MAG_READ_FIXTURE") {
				t.Error("OpenCode did not send the fixture file as a tool result")
			}
			emit(`{"type":"response.output_text.delta","delta":"MAG_OPENCODE_OK"}`)
			emit(`{"type":"response.completed","response":{"id":"resp_fixture","status":"completed","output":[],"usage":{"input_tokens":12,"output_tokens":5,"total_tokens":17}}}`)
		default:
			t.Error("unexpected extra inference attempt")
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	client := &openCodeFixtureClient{syntheticClient{upstream: target}}
	gateway, key := newScopedCodexServer(t, &config.Config{
		Groups: map[string]config.Group{"team": {Subscriptions: []string{"test"}}},
	}, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{
		"test": {Client: client},
	}})
	defer gateway.Close()

	home, workspace := t.TempDir(), t.TempDir()
	settings := fmt.Sprintf(`{
		"providers": {
			"mag": {
				"package": "@opencode/ai/providers/openai-compatible",
				"settings": {"baseURL": %q, "apiKey": "{env:MAG_CLIENT_KEY}"},
				"discovery": {"format": "openai"}
			}
		},
		"permissions": [
			{"action":"*","resource":"*","effect":"deny"},
			{"action":"read","resource":"fixture.txt","effect":"allow"}
		]
	}`, gateway.URL+"/team/v1")
	if !json.Valid([]byte(settings)) {
		t.Fatal("invalid fixture configuration")
	}
	for name, content := range map[string]string{
		"opencode.json": settings,
		"fixture.txt":   "MAG_READ_FIXTURE",
	} {
		if err := os.WriteFile(filepath.Join(workspace, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	env := []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + home, "USERPROFILE=" + home,
		"XDG_CONFIG_HOME=" + filepath.Join(home, "config"), "XDG_DATA_HOME=" + filepath.Join(home, "data"),
		"XDG_STATE_HOME=" + filepath.Join(home, "state"), "XDG_CACHE_HOME=" + filepath.Join(home, "cache"),
		"MAG_CLIENT_KEY=" + key,
		"HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1",
		"NO_PROXY=127.0.0.1,localhost",
		"http_proxy=http://127.0.0.1:1", "https_proxy=http://127.0.0.1:1", "all_proxy=http://127.0.0.1:1",
		"no_proxy=127.0.0.1,localhost",
	}
	run := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, opencode, args...)
		cmd.Dir, cmd.Env = workspace, env
		return cmd.CombinedOutput()
	}
	models, err := run("models", "--standalone")
	if err != nil || !strings.Contains(string(models), "mag/fixture-code") {
		t.Fatalf("OpenCode discovery (%d requests): %v\n%s", discovery.Load(), err, models)
	}
	// A fresh standalone run can resolve its model before discovery finishes.
	settings = strings.Replace(settings, `"discovery": {"format": "openai"}`, `"models": {"fixture-code": {"capabilities": {"tools": true, "input": ["text"], "output": ["text"]}}}`, 1)
	if err := os.WriteFile(filepath.Join(workspace, "opencode.json"), []byte(settings), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := run("run", "--standalone", "--model", "mag/fixture-code", "Read fixture.txt and respond.")
	if err != nil || !strings.Contains(string(out), "MAG_OPENCODE_OK") {
		t.Fatalf("OpenCode (catalog requests %d, turns %d): %v\n%s", discovery.Load(), turns.Load(), err, out)
	}
	if discovery.Load() == 0 || turns.Load() != 2 {
		t.Fatalf("expected discovery and two turns, catalog requests %d, turns %d", discovery.Load(), turns.Load())
	}
}
