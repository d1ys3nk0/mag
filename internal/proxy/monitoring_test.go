package proxy_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/gorilla/websocket"
)

func monitoredProxy(upstream *httptest.Server, events chan<- metrics.Event) http.Handler {
	target, _ := url.Parse(upstream.URL)
	return proxy.NewMonitoredRouter(func(_, _ string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Select: func(context.Context, http.Header) (proxy.Source, int) {
			return source{target}, 0
		}}, 0
	}, func(_ context.Context, e metrics.Event) { events <- e })
}

func TestMonitoringObservesCompressedHTTPWithoutChangingForwarding(t *testing.T) {
	var compressed bytes.Buffer
	zip := gzip.NewWriter(&compressed)
	_, _ = io.WriteString(zip, `{"model":"test","instructions":"Use short answers","input":"a fixture prompt"}`)
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, compressed.Bytes()) || r.Header.Get("Content-Encoding") != "gzip" {
			t.Error("monitoring changed the forwarded request")
		}
		if r.Header.Get("X-Mag-Session-Title") != "" {
			t.Error("administrative title was forwarded to the provider")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"test","usage":{"input_tokens":23,"output_tokens":5}}`)
	}))
	defer upstream.Close()

	events := make(chan metrics.Event, 2)
	request := httptest.NewRequest(http.MethodPost, "/fixture/v1/responses", bytes.NewReader(compressed.Bytes()))
	request.Header.Set("Content-Encoding", "gzip")
	request.Header.Set("Originator", "codex_cli_rs")
	request.Header.Set("Thread-Id", "chat")
	request.Header.Set("Session-Id", "shared")
	request.Header.Set("X-Mag-Session-Title", "Fixture chat")
	result := httptest.NewRecorder()
	monitoredProxy(upstream, events).ServeHTTP(result, request)
	if result.Code != http.StatusOK || len(events) != 1 {
		t.Fatalf("unexpected status/observation count: %d / %d", result.Code, len(events))
	}
	event := <-events
	s := event.Session
	if s == nil || s.ChatID != "thread:chat" || s.Group != "fixture" || s.Title != "Fixture chat" ||
		s.Context == nil || s.Context.Base == nil || event.Usage["input"] != 23 {
		t.Fatalf("unexpected observation: %+v context: %+v", event, s)
	}
}

func TestMonitoringWebSocketWarmupAndModelChange(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		for i, model := range []string{"first", "first", "second"} {
			if _, _, err := conn.ReadMessage(); err != nil {
				t.Error(err)
				return
			}
			response := fmt.Sprintf(`{"type":"response.completed","response":{"id":"r%d","model":"%s","usage":{"input_tokens":%d,"output_tokens":5}}}`, i, model, 20+i)
			if err := conn.WriteMessage(websocket.TextMessage, []byte(response)); err != nil {
				t.Error(err)
				return
			}
		}
	}))
	defer upstream.Close()
	events := make(chan metrics.Event, 8)
	server := httptest.NewServer(monitoredProxy(upstream, events))
	defer server.Close()
	headers := http.Header{"Originator": {"codex_chatgpt_desktop"}, "Thread-Id": {"chat"}}
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/fixture/v1/responses", headers)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for _, payload := range []string{
		`{"type":"response.create","generate":false,"instructions":"You are an assistant.","input":[]}`,
		`{"type":"response.create","previous_response_id":"r0","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"fixture"}]}]}`,
		`{"type":"response.create","input":[]}`,
	} {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Fatal(err)
		}
	}
	var turns []metrics.Event
	for range 4 {
		select {
		case e := <-events:
			if !e.Connection {
				turns = append(turns, e)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing turn observation")
		}
	}
	if len(turns) != 3 || turns[0].Session != nil || turns[1].Session == nil || turns[2].Session == nil {
		t.Fatalf("warmup and generations were misclassified: %+v", turns)
	}
	first, second := turns[1], turns[2]
	if first.Session.ChatID != second.Session.ChatID || first.Model != "first" || second.Model != "second" ||
		first.Usage["input"] != 21 || first.Session.Context == nil || first.Session.Context.Base == nil {
		t.Fatalf("broken continuation observation: %+v %+v", first, second)
	}
}

func TestMonitoringPreservesChatAttributionBeforeResponsesHTTPNormalization(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || bytes.Contains(body, []byte("client_metadata")) {
			t.Error("adapter forwarded private client metadata")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":31,\"output_tokens\":2}}}\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	events := make(chan metrics.Event, 2)
	handler := proxy.NewMonitoredRouter(func(_, _ string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, ResponsesHTTPCompat: true,
			Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, func(_ context.Context, e metrics.Event) { events <- e })
	result := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/adapter/v1/responses", strings.NewReader(
		`{"model":"m","input":"hello","client_metadata":{"thread_id":"fixture","thread_title":"Adapter chat"}}`))
	handler.ServeHTTP(result, request)
	if result.Code != http.StatusOK || len(events) != 1 {
		t.Fatalf("unexpected status/observation count: %d / %d", result.Code, len(events))
	}
	event := <-events
	if event.Session == nil || event.Session.ChatID != "thread:fixture" || event.Session.Title != "Adapter chat" ||
		event.Session.Context != nil || event.Usage["input"] != 31 {
		t.Fatalf("wrong adapter observation: %+v", event)
	}
}
