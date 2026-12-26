package router_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
	"github.com/gorilla/websocket"
)

type accessSource struct {
	fake
	target *url.URL
	calls  atomic.Int32
}

func (s *accessSource) Target(_, path string) (*url.URL, int) {
	s.calls.Add(1)
	u := *s.target
	u.Path = "/backend-api/codex" + strings.TrimPrefix(path, "/v1")
	return &u, 0
}

func TestScopedKeysBeforeProviderAccess(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/backend-api/codex/") || r.Header.Get("Authorization") != "Bearer token" {
			http.Error(w, "unexpected upstream request", http.StatusBadRequest)
			return
		}
		if r.Header.Get("Upgrade") != "" {
			upgrader := websocket.Upgrader{}
			c, err := upgrader.Upgrade(w, r, nil)
			if err == nil {
				_ = c.Close()
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	source := &accessSource{fake: fake{"shared"}, target: target}
	root := t.TempDir()
	keys := clientkey.Open(root)
	group := config.Group{Subscriptions: []string{"shared"}}
	cfg := &config.Config{Groups: map[string]config.Group{"default": group, "personal": group}}
	start := func() *httptest.Server {
		reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"shared": {Client: source}}}
		routes := router.New(cfg, reg)
		return httptest.NewServer(routes.RequireKey(keys, proxy.NewRouter(routes.Resolve, "")))
	}
	server := start()
	defer func() { server.Close() }()
	check := func(method, path, key string, want int) {
		t.Helper()
		before := source.calls.Load()
		req, err := http.NewRequest(method, server.URL+path, strings.NewReader(`{"model":"test"}`))
		if err != nil {
			t.Fatal(err)
		}
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s %s: got %d, want %d", method, path, resp.StatusCode, want)
		}
		if want >= 400 && source.calls.Load() != before {
			t.Fatal("rejected request selected a provider")
		}
	}
	create := func(group string) (clientkey.Key, string) {
		t.Helper()
		key, secret, err := keys.Create(group, []string{group})
		if err != nil {
			t.Fatal(err)
		}
		return key, secret
	}
	check("GET", "/default/v1/models", "", 401)
	service, serviceSecret := create("default")
	personal, personalSecret := create("personal")
	for _, endpoint := range []struct{ method, path string }{{"GET", "models"}, {"POST", "responses"}, {"POST", "responses/compact"}} {
		check(endpoint.method, "/default/v1/"+endpoint.path, serviceSecret, 204)
		check(endpoint.method, "/personal/v1/"+endpoint.path, personalSecret, 204)
		check(endpoint.method, "/personal/v1/"+endpoint.path, serviceSecret, 401)
		check(endpoint.method, "/default/v1/"+endpoint.path, "old-shared-token", 401)
		check(endpoint.method, "/v1/"+endpoint.path, serviceSecret, 404)
	}
	check("GET", "/unknown/v1/models", serviceSecret, 404)
	for _, tc := range []struct {
		key  string
		code int
	}{{personalSecret, 101}, {serviceSecret, 401}, {"", 401}} {
		before := source.calls.Load()
		c, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/personal/v1/responses", http.Header{"Authorization": {"Bearer " + tc.key}})
		if c != nil {
			c.Close()
		}
		if resp == nil || resp.StatusCode != tc.code {
			t.Fatalf("WebSocket response %v: %v", resp, err)
		}
		if tc.code != 101 && source.calls.Load() != before {
			t.Fatal("rejected WebSocket selected a provider")
		}
	}
	if err := keys.Revoke(service.ID); err != nil {
		t.Fatal(err)
	}
	check("GET", "/default/v1/models", serviceSecret, 401)
	server.Close()
	server = start()
	check("GET", "/personal/v1/models", personalSecret, 204)
	if err := keys.Revoke(personal.ID); err != nil {
		t.Fatal(err)
	}
	check("GET", "/personal/v1/models", personalSecret, 401)
	if err := os.Remove(filepath.Join(root, "client-keys.json")); err != nil {
		t.Fatal(err)
	}
	check("GET", "/personal/v1/models", personalSecret, 401)
}
