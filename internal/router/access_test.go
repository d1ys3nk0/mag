package router_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/state"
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

}

func TestAuthenticatedOwnersIsolateBindingsAndServiceResumesLegacy(t *testing.T) {
	root := t.TempDir()
	keys := clientkey.Open(root)
	first, firstSecret, err := keys.Create("Same name", []string{"default", "other"})
	if err != nil {
		t.Fatal(err)
	}
	second, secondSecret, err := keys.Create("Same name", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	_, serviceSecret, err := keys.CreateService("Service client", []string{"adapter"}, "default")
	if err != nil {
		t.Fatal(err)
	}
	group := config.Group{Subscriptions: []string{"a", "b"}}
	cfg := &config.Config{Groups: map[string]config.Group{"default": group, "other": {Subscriptions: []string{"b"}}, "adapter": group}}
	reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{"a": {Client: &fake{"a"}}, "b": {Client: &fake{"b"}}}}
	if _, err := affinity.New(root).Reconcile("default", "shared", "shared", func(*affinity.Binding) (affinity.Binding, error) {
		return affinity.Binding{Subscription: "b", Account: "b"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	r := router.New(cfg, reg)
	check := func(group, secret string, withThread bool, status int, account string) {
		t.Helper()
		handle := r.RequireKey(keys, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			route, code := r.Resolve(req.Method, req.URL.Path)
			if code != 0 {
				w.WriteHeader(code)
				return
			}
			source, code := route.Select(req.Context(), req.Header)
			if code != 0 {
				w.WriteHeader(code)
				return
			}
			auth, _, err := source.Authorization(req.Context())
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.WriteString(w, auth.Get("Chatgpt-Account-Id"))
		}))
		req := httptest.NewRequest(http.MethodPost, "/"+group+"/v1/responses", nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		req.Header.Set("Owner-Id", second.OwnerID)
		req.Header.Set("Session-Id", "shared")
		if withThread {
			req.Header.Set("Thread-Id", "shared")
		}
		response := httptest.NewRecorder()
		handle.ServeHTTP(response, req)
		if response.Code != status || (account != "" && response.Body.String() != account) {
			t.Fatalf("group %s got status %d and account %q, want %d and %q", group, response.Code, response.Body.String(), status, account)
		}
	}
	check("default", firstSecret, true, 200, "a")
	check("default", secondSecret, true, 200, "b")
	check("adapter", serviceSecret, true, 200, "b")
	check("default", serviceSecret, true, 401, "")
	check("adapter", firstSecret, true, 401, "")
	check("other", firstSecret, true, 200, "b")
	_, replacement, err := keys.Replace(first.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.RevokeManaged(first.ID); err != nil {
		t.Fatal(err)
	}
	r = router.New(cfg, reg)
	check("default", replacement, false, 200, "a")
	check("default", firstSecret, true, 401, "")
	check("default", secondSecret, false, 200, "b")
}

func TestSingleSubscriptionWebSocketBindsFrameIdentityToOwner(t *testing.T) {
	var generations atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{Subprotocols: []string{"responses.test"}}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		for {
			kind, payload, err := ws.ReadMessage()
			if err != nil {
				return
			}
			generations.Add(1)
			if ws.WriteMessage(kind, payload) != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	keys := clientkey.Open(root)
	first, firstSecret, err := keys.Create("first", []string{"direct"})
	if err != nil {
		t.Fatal(err)
	}
	_, secondSecret, err := keys.Create("second", []string{"direct"})
	if err != nil {
		t.Fatal(err)
	}
	start := func(account string) *httptest.Server {
		cfg := &config.Config{Groups: map[string]config.Group{"direct": {Subscriptions: []string{"single"}}}}
		reg := &subscription.Registry{Root: root, Subscriptions: map[string]*subscription.Subscription{
			"single": {Client: &accessSource{fake: fake{account}, target: target}},
		}}
		routes := router.New(cfg, reg)
		return httptest.NewServer(routes.RequireKey(keys, proxy.NewRouter(routes.Resolve, "")))
	}
	send := func(server *httptest.Server, secret, frame string, allowed bool) {
		t.Helper()
		dialer := websocket.Dialer{Subprotocols: []string{"unsupported", "responses.test"}, HandshakeTimeout: 5 * time.Second}
		ws, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/direct/v1/responses", http.Header{"Authorization": {"Bearer " + secret}})
		if err != nil {
			t.Fatal(err)
		}
		defer ws.Close()
		if ws.Subprotocol() != "responses.test" {
			t.Fatalf("unexpected subprotocol %q", ws.Subprotocol())
		}
		_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		if err := ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
			t.Fatal(err)
		}
		_, payload, err := ws.ReadMessage()
		if allowed {
			if err != nil || string(payload) != frame {
				t.Fatalf("expected unchanged frame, got %q: %v", payload, err)
			}
		} else if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
			t.Fatalf("expected policy close, got %q: %v", payload, err)
		}
	}

	const identified = `{"type":"response.create","client_metadata":{"thread_id":"shared-thread","session_id":"shared-session"}}`
	const anonymous = `{"type":"response.create"}`
	before := start("original-account")
	defer before.Close()
	send(before, firstSecret, identified, true)
	before.Close()
	_, replacement, err := keys.Replace(first.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.RevokeManaged(first.ID); err != nil {
		t.Fatal(err)
	}
	restarted := start("original-account")
	defer restarted.Close()
	send(restarted, replacement, identified, true)
	restarted.Close()

	reconfigured := start("different-account")
	defer reconfigured.Close()
	send(reconfigured, replacement, identified, false)
	send(reconfigured, secondSecret, identified, true)
	send(reconfigured, replacement, anonymous, true)
	if got := generations.Load(); got != 4 {
		t.Fatalf("upstream received %d frames, want 4", got)
	}
}

func TestWebSocketModelGrantAppliesToEveryTurn(t *testing.T) {
	var frames atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		socket, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer socket.Close()
		for {
			kind, data, err := socket.ReadMessage()
			if err != nil {
				return
			}
			frames.Add(1)
			if socket.WriteMessage(kind, data) != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, subscriptions := range [][]string{{"one"}, {"one", "two"}} {
		t.Run(strings.Join(subscriptions, "-"), func(t *testing.T) {
			root := t.TempDir()
			keys := clientkey.Open(root)
			p := clientkey.Permissions{
				Groups: clientkey.Filter{Only: []string{"apps"}},
				Models: clientkey.Filter{Only: []string{"allowed"}},
			}
			if _, err := keys.CreateUser("alice", p); err != nil {
				t.Fatal(err)
			}
			_, token, err := keys.IssueUser("alice", "App", clientkey.Permissions{}, false, "", "")
			if err != nil {
				t.Fatal(err)
			}
			sources := make(map[string]*subscription.Subscription)
			for _, name := range subscriptions {
				sources[name] = &subscription.Subscription{Client: &accessSource{fake: fake{name}, target: target}}
			}
			cfg := &config.Config{Groups: map[string]config.Group{"apps": {Subscriptions: subscriptions}}}
			r := router.New(cfg, &subscription.Registry{Root: root, Subscriptions: sources})
			server := httptest.NewServer(r.RequireKey(keys, proxy.NewRouter(r.Resolve, "")))
			defer server.Close()
			dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
			connect := func() *websocket.Conn {
				t.Helper()
				ws, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/apps/v1/responses", http.Header{"Authorization": {"Bearer " + token}})
				if err != nil {
					t.Fatal(err)
				}
				_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
				return ws
			}
			before := frames.Load()
			ws := connect()
			if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"hidden"}`)); err != nil {
				t.Fatal(err)
			}
			_, _, err = ws.ReadMessage()
			_ = ws.Close()
			if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) || frames.Load() != before {
				t.Fatalf("denied first frame reached upstream: %v", err)
			}
			ws = connect()
			defer ws.Close()
			const allowed = `{"type":"response.create","model":"allowed"}`
			if err := ws.WriteMessage(websocket.TextMessage, []byte(allowed)); err != nil {
				t.Fatal(err)
			}
			if _, echoed, err := ws.ReadMessage(); err != nil || string(echoed) != allowed {
				t.Fatalf("allowed turn: %s %v", echoed, err)
			}
			if err := keys.UpdateUser("alice", "", func(p *clientkey.Permissions) {
				p.Models = clientkey.Filter{Deny: []string{"allowed"}}
			}); err != nil {
				t.Fatal(err)
			}
			const newlyAllowed = `{"type":"response.create","model":"hidden"}`
			if err := ws.WriteMessage(websocket.TextMessage, []byte(newlyAllowed)); err != nil {
				t.Fatal(err)
			}
			if _, echoed, err := ws.ReadMessage(); err != nil || string(echoed) != newlyAllowed {
				t.Fatalf("newly authorized turn: %s %v", echoed, err)
			}
			if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create"}`)); err != nil {
				t.Fatal(err)
			}
			_, _, err = ws.ReadMessage()
			if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) || frames.Load() != before+2 {
				t.Fatalf("denied later frame reached upstream: %v", err)
			}
		})
	}
}

func TestUnavailableRegistryReturnsServiceUnavailable(t *testing.T) {
	root := t.TempDir()
	store, err := state.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	keys := clientkey.FromStore(root, store)
	_, token, err := keys.Create("Client", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Groups: map[string]config.Group{"default": {}}}
	routes := router.New(cfg, &subscription.Registry{Root: root})
	handler := routes.RequireKey(keys, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("request reached gateway with an unavailable registry")
	}))
	request := httptest.NewRequest(http.MethodGet, "/default/v1/models", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unexpected status for registry failure: %d", response.Code)
	}
}
