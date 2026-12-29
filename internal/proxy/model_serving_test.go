package proxy_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/subscription"
	"github.com/gorilla/websocket"
)

func TestGroupedGPTModelServing(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" || r.Header.Get("Authorization") != "Bearer synthetic" {
			t.Errorf("unexpected upstream route or authorization: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var payload struct {
			Model string `json:"model"`
			Input []struct {
				Role string `json:"role"`
			} `json:"input"`
			Stream bool `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || len(payload.Input) != 1 || payload.Input[0].Role != "user" || !payload.Stream {
			t.Errorf("unexpected upstream request: %+v (%v)", payload, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fixture\",\"status\":\"completed\",\"model\":%q,\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"fixture answer\"}]}]}}\n\n", payload.Model)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	gateway, key := newScopedCodexServer(t, &config.Config{
		Groups: map[string]config.Group{"team": {Subscriptions: []string{"test"}}},
	}, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{
		"test": {Client: &syntheticClient{upstream: target}},
	}})

	defer gateway.Close()

	for _, model := range []string{"gpt-6-luna", "gpt-6.1-terra", "gpt-6.2-sol", "gpt-6.3-astra"} {
		for _, api := range []struct {
			path, input, result string
		}{
			{"responses", `"input":"fixture prompt"`, "resp_fixture"},
			{"chat/completions", `"messages":[{"role":"user","content":"fixture prompt"}]`, "chat.completion"},
		} {
			t.Run(model+"/"+api.path, func(t *testing.T) {
				payload := fmt.Sprintf(`{"model":%q,%s}`, model, api.input)
				req, err := http.NewRequest(http.MethodPost, gateway.URL+"/team/v1/"+api.path, strings.NewReader(payload))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+key)
				req.Header.Set("Content-Type", "application/json")
				resp, err := gateway.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				var result json.RawMessage
				if err := json.NewDecoder(resp.Body).Decode(&result); resp.StatusCode != http.StatusOK || err != nil || !strings.Contains(string(result), api.result) || !strings.Contains(string(result), "fixture answer") {
					t.Fatalf("status %d response %s error %v", resp.StatusCode, result, err)
				}
			})
		}
	}
}

type groupedAccountClient struct {
	syntheticClient
	account string
}

func (s *groupedAccountClient) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer synthetic"}, "Chatgpt-Account-Id": {s.account}}, 1, nil
}

func TestGroupedGPTQuotaRejectionDoesNotReplay(t *testing.T) {
	var first, second atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Chatgpt-Account-Id") {
		case "a":
			first.Add(1)
			w.Header().Set("Retry-After", "90")
			http.Error(w, "provider quota reached", http.StatusTooManyRequests)
		case "b":
			second.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fixture\",\"status\":\"completed\",\"output\":[]}}\n\n")
		default:
			t.Error("unexpected subscription account")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	gateway, key := newScopedCodexServer(t, &config.Config{
		Groups: map[string]config.Group{"team": {Subscriptions: []string{"a", "b"}}},
	}, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{
		"a": {Client: &groupedAccountClient{syntheticClient{target}, "a"}},
		"b": {Client: &groupedAccountClient{syntheticClient{target}, "b"}},
	}})
	defer gateway.Close()
	call := func(status int) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, gateway.URL+"/team/v1/chat/completions",
			strings.NewReader(`{"model":"gpt-6-luna","messages":[{"role":"user","content":"fixture"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := gateway.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, readErr := io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != status {
			t.Fatalf("status %d, want %d (read: %v)", resp.StatusCode, status, readErr)
		}
		return resp
	}
	if resp := call(http.StatusTooManyRequests); resp.Header.Get("Retry-After") != "90" {
		t.Fatal("upstream Retry-After was lost")
	}
	if first.Load() != 1 || second.Load() != 0 {
		t.Fatal("failed request was replayed")
	}
	call(http.StatusOK)
	call(http.StatusOK)
	if first.Load() != 1 || second.Load() != 2 {
		t.Fatal("subsequent requests did not stay with the replacement subscription")
	}
}

func TestGroupedGPTChatStreamCancellation(t *testing.T) {
	disconnected := make(chan struct{})
	stop := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_fixture\",\"model\":\"gpt-6-luna\",\"created_at\":1}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"live output\"}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(disconnected)
		case <-stop:
		}
	}))
	defer upstream.Close()
	defer close(stop)
	target, _ := url.Parse(upstream.URL)
	gateway, key := newScopedCodexServer(t, &config.Config{
		Groups: map[string]config.Group{"team": {Subscriptions: []string{"test"}}},
	}, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{
		"test": {Client: &syntheticClient{upstream: target}},
	}})
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+"/team/v1/chat/completions",
		strings.NewReader(`{"model":"gpt-6-luna","stream":true,"messages":[{"role":"user","content":"fixture"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := gateway.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	chunk, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.HasPrefix(chunk, "data: ") || !strings.Contains(chunk, "chat.completion.chunk") {
		t.Fatalf("did not receive a streamed chunk before upstream completion: %s (%v)", chunk, err)
	}
	cancel()
	select {
	case <-disconnected:
	case <-time.After(5 * time.Second):
		t.Fatal("downstream cancellation did not reach upstream")
	}
}

func TestGroupedGPTWebSocketEnforcesQuotaOnNextTurn(t *testing.T) {
	var generations atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		socket, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer socket.Close()
		for {
			kind, payload, err := socket.ReadMessage()
			if err != nil {
				return
			}
			generations.Add(1)
			if err := socket.WriteMessage(kind, payload); err != nil {
				return
			}
			if err := socket.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","status":429,"error":{"code":"usage_limit_reached"}}`)); err != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	gateway, key := newScopedCodexServer(t, &config.Config{
		Groups: map[string]config.Group{"team": {Subscriptions: []string{"test"}}},
	}, &subscription.Registry{Root: t.TempDir(), Subscriptions: map[string]*subscription.Subscription{
		"test": {Client: &syntheticClient{upstream: target}},
	}})
	defer gateway.Close()
	header := http.Header{"Authorization": {"Bearer " + key}, "Thread-Id": {"fixture-thread"}}
	socket, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(gateway.URL, "http")+"/team/v1/responses", header)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	_ = socket.SetReadDeadline(time.Now().Add(5 * time.Second))
	turn := []byte(`{"type":"response.create","model":"gpt-6-luna"}`)
	if err := socket.WriteMessage(websocket.TextMessage, turn); err != nil {
		t.Fatal(err)
	}
	if _, _, err := socket.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	if _, payload, err := socket.ReadMessage(); err != nil || !strings.Contains(string(payload), "usage_limit_reached") {
		t.Fatalf("provider quota error was lost: %q (%v)", payload, err)
	}
	if err := socket.WriteMessage(websocket.TextMessage, turn); err != nil {
		t.Fatal(err)
	}
	if _, _, err := socket.ReadMessage(); !websocket.IsCloseError(err, websocket.ClosePolicyViolation) || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("expected quota rejection on the second turn: %v", err)
	}
	if got := generations.Load(); got != 1 {
		t.Fatalf("upstream received %d turns, want 1", got)
	}
}
