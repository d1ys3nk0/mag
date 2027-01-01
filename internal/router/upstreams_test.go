package router_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

type chatServer struct {
	fake
	base string
}

func (s *chatServer) Target(_, path string) (*url.URL, int) {
	u, _ := url.Parse(s.base + path)
	return u, 0
}

func TestCodexCatalogResponsesLiteByGroup(t *testing.T) {
	const version = "0.180.0"
	const modelFields = `"slug":"gpt-6.2-sol","context_window":272000,"extra":{"value":9007199254740993}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("client_version") != version || r.Header.Get("Authorization") != "Bearer token" {
			t.Error("catalog request lost version or upstream authorization")
		}
		io.WriteString(w, `{"models":[{`+modelFields+`,"use_responses_lite":true},{"slug":"gpt-6-luna","use_responses_lite":true}],"extra":"preserve"}`)
	}))
	defer upstream.Close()

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(`subscriptions:
  a: {provider: chatgpt}
groups:
  user:
    subscriptions: [a]
    strategy: round-robin
    disable_responses_lite_for: [gpt-6.2-sol]
  native:
    subscriptions: [a]
    strategy: round-robin
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	reg := &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{
		"a": {Client: &chatServer{fake{"a"}, upstream.URL}},
	}}
	h := proxy.NewRouter(router.New(cfg, reg).Resolve, "client")
	for _, tc := range []struct {
		group, lite string
	}{{"user", "false"}, {"native", "true"}} {
		t.Run(tc.group, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/"+tc.group+"/v1/models?client_version="+version, nil)
			req.Header.Set("Authorization", "Bearer client")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			var result struct {
				Models []map[string]json.RawMessage
				Extra  string
			}
			if err := json.Unmarshal(w.Body.Bytes(), &result); w.Code != http.StatusOK || err != nil || len(result.Models) != 2 {
				t.Fatalf("unexpected catalog: %d %s", w.Code, w.Body)
			}
			sol, luna := result.Models[0], result.Models[1]
			if string(sol["slug"]) != `"gpt-6.2-sol"` || string(sol["use_responses_lite"]) != tc.lite ||
				string(sol["context_window"]) != "272000" || string(sol["extra"]) != `{"value":9007199254740993}` ||
				string(luna["slug"]) != `"gpt-6-luna"` || string(luna["use_responses_lite"]) != "true" || result.Extra != "preserve" {
				t.Fatalf("unexpected catalog metadata: %s", w.Body)
			}
		})
	}
}

func TestMixedRouting(t *testing.T) {
	calls := make(chan string, 16)
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls <- r.URL.Path
		if r.Header.Get("Authorization") != "" || r.Header.Get("ChatGPT-Account-ID") != "" || r.Header.Get("Cookie") != "" {
			t.Error("credentials leaked")
		}
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(429)
	}))
	defer local.Close()
	chat := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Error("wrong credential")
		}
		if r.Method == "GET" {
			if r.URL.RawQuery == "" {
				io.WriteString(w, `{"data":[{"id":"other-gpt"},{"id":"hidden"}]}`)
				return
			}
			if r.URL.Query().Get("client_version") != "test" {
				t.Error("missing client version")
			}
			io.WriteString(w, `{"models":[{"slug":"gpt","description":"preserve","use_responses_lite":true},{"slug":"gpt"},{"slug":"hidden"}]}`)
			return
		}
		calls <- r.Header.Get("ChatGPT-Account-ID")
	}))
	defer chat.Close()
	root := t.TempDir()
	path := filepath.Join(root, "config.yaml")
	data := fmt.Sprintf(`server: {host: localhost, port: 8080}
subscriptions: {a: {provider: chatgpt}, b: {provider: chatgpt}}
upstreams:
  gpu:
    provider: openai-compatible
    base_url: %s/base/v1
    unauthenticated: true
    wire_api: responses
    models:
      local: {display_name: Local, context_window: 8192, tools: true}
      hidden: {display_name: Hidden, context_window: 8192}
groups:
  mix:
    subscriptions: [a,b]
    upstreams: [gpu]
    strategy: round-robin
    models: {only: [gpt,other-gpt,local]}
    disable_responses_lite_for: [gpt]
  solo: {upstreams: [gpu], strategy: round-robin}
`, local.URL)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{}}
	for _, name := range []string{"a", "b"} {
		reg.Subscriptions[name] = &subscription.Subscription{Client: &chatServer{fake{name}, chat.URL}}
	}
	var last metrics.Event
	h := proxy.NewObservedRouter(router.New(cfg, reg).Resolve, "client", func(_ context.Context, e metrics.Event) { last = e })
	send := func(method, path, payload string, want int) string {
		t.Helper()
		r := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(payload))
		r.Header.Set("Authorization", "Bearer client")
		r.Header.Set("Cookie", "private")
		r.Header.Set("thread-id", "same-thread")
		r.Header.Set("Originator", "codex_cli_rs")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: got %d %s, want %d", path, w.Code, w.Body, want)
		}
		if want == 429 && w.Header().Get("Retry-After") != "30" {
			t.Fatal("lost Retry-After")
		}
		return w.Body.String()
	}
	catalog := func(path, want string) {
		t.Helper()
		var result struct {
			Models []struct {
				Slug, Description string
				UseResponsesLite  *bool `json:"use_responses_lite"`
			}
		}
		body := send("GET", path, "", 200)
		if json.Unmarshal([]byte(body), &result) != nil {
			t.Fatal(body)
		}
		var ids []string
		for _, m := range result.Models {
			ids = append(ids, m.Slug)
			if m.Slug == "gpt" && (m.Description != "preserve" || m.UseResponsesLite == nil || *m.UseResponsesLite) {
				t.Fatalf("unexpected GPT metadata: %s", body)
			}
		}
		if strings.Join(ids, ",") != want {
			t.Fatal(body)
		}
	}
	catalog("/mix/v1/models?client_version=test", "gpt,local")
	catalog("/solo/v1/models", "hidden,local")
	for _, m := range []string{"gpt", "local", "gpt"} {
		code, route := 200, "a"
		if m == "local" {
			code, route = 429, "/base/v1/responses"
		}
		send("POST", "/mix/v1/responses", fmt.Sprintf(`{"model":%q}`, m), code)
		if len(calls) != 1 || <-calls != route {
			t.Fatal("incorrect route or replay", m)
		}
	}
	send("POST", "/mix/v1/responses", `{"model":"hidden"}`, 403)
	send("POST", "/solo/v1/responses", `{"model":"unknown"}`, 404)
	if last.Model != "_unknown" {
		t.Errorf("rejected ID became a metrics label: %s", last.Model)
	}
	send("POST", "/solo/v1/responses", `{"model":"local","model":"gpt"}`, 400)
	send("GET", "/mix/v1/responses", "", 405)
	if len(calls) != 0 {
		t.Fatal("rejected request was forwarded")
	}
	catalog("/mix/v1/models", "other-gpt,local")
	chat.Close()
	catalog("/mix/v1/models?client_version=test", "local")
}

func TestUpstreamCredentialsAndUsage(t *testing.T) {
	cfg := &config.Config{Groups: map[string]config.Group{"team": {Upstreams: []string{"one", "two"}}}, Upstreams: map[string]config.Upstream{}}
	reg := &subscription.Registry{Root: t.TempDir(), UpstreamTokens: map[string]string{}}
	for _, name := range []string{"one", "two"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer key-"+name || r.Header.Get("X-Api-Key") != "" || r.Header.Get("Chatgpt-Account-Id") != "" || r.URL.RawQuery != "" {
				t.Error("wrong credentials or forwarded client metadata")
			}
			if r.URL.Path != "/v1/responses/compact" {
				t.Error("wrong destination")
			}
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"usage":{"input_tokens":43,"output_tokens":7}}`)
		}))
		defer server.Close()
		cfg.Upstreams[name] = config.Upstream{BaseURL: server.URL + "/v1/", Models: map[string]config.Model{name: {ContextWindow: 4096}}}
		reg.UpstreamTokens[name] = "key-" + name
	}
	var events []metrics.Event
	h := proxy.NewObservedRouter(router.New(cfg, reg).Resolve, "client", func(_ context.Context, e metrics.Event) { events = append(events, e) })
	for i, name := range []string{"one", "two"} {
		req := httptest.NewRequest("POST", "/team/v1/responses/compact?private=1", strings.NewReader(fmt.Sprintf(`{"model":%q}`, name)))
		req.Header.Set("Authorization", "Bearer client")
		req.Header.Set("X-Api-Key", "private")
		req.Header.Set("Chatgpt-Account-Id", "private")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 200 || len(events) != i+1 || events[i].Model != name || events[i].Usage["input"] != 43 || events[i].Usage["output"] != 7 {
			t.Fatalf("status %d events %+v", w.Code, events)
		}
	}
}
