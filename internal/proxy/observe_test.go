package proxy_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/policy"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/gorilla/websocket"
	"go.yaml.in/yaml/v3"
)

func (m allowedModel) Lists(id string) bool { return m.Allows(id) }

type attributedSource struct{ source }

func (attributedSource) GroupName() string        { return "team" }
func (attributedSource) SubscriptionName() string { return "primary" }

func observedProxy(upstream *httptest.Server, events chan<- metrics.Event) http.Handler {
	target, _ := url.Parse(upstream.URL)
	return proxy.NewObservedRouter(func(_, path string) (proxy.Route, int) {
		return proxy.Route{Path: path, Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return attributedSource{source{target}}, 0 }}, 0
	}, "", func(_ context.Context, e metrics.Event) { events <- e })
}

func TestHTTPUsageReportsTerminalEventOnce(t *testing.T) {
	const stream = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\r\n\r\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":5,\"input_tokens_details\":{\"cached_tokens\":1},\"output_tokens_details\":{\"reasoning_tokens\":2}}}}\n\n" +
		"data: {\"type\":\"response.completed\"}\n\n"
	const document = `{"status":"completed","usage":{"input_tokens":3,"output_tokens":5,"input_tokens_details":{"cached_tokens":1},"output_tokens_details":{"reasoning_tokens":2}}}`
	for _, tc := range []struct {
		name, mime, output, outcome string
		hasUsage, hasFirstToken     bool
		split                       int
	}{
		{"stream", "text/event-stream", stream, "success", true, true, 0},
		{"plain stream", "text/plain; charset=utf-8", "\r\n" + stream, "success", true, true, 4},
		{"missing stream media type", "", stream, "success", true, true, 0},
		{"nonstream", "application/json", document, "success", true, false, 0},
		{"missing JSON media type", "", "\n " + document, "success", true, false, 0},
		{"early end", "text/plain", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\n", "error", false, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.mime)
				if tc.split > 0 {
					_, _ = io.WriteString(w, tc.output[:tc.split])
					w.(http.Flusher).Flush()
				}
				for _, line := range strings.SplitAfter(tc.output[tc.split:], "\n") {
					_, _ = io.WriteString(w, line)
					w.(http.Flusher).Flush()
				}
			}))
			defer upstream.Close()
			events := make(chan metrics.Event, 2)
			w := httptest.NewRecorder()
			observedProxy(upstream, events).ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"allowed"}`)))
			if w.Code != 200 || w.Body.String() != tc.output {
				t.Fatalf("payload changed: %d %q", w.Code, w.Body.String())
			}
			if len(events) != 1 {
				t.Fatalf("recorded %d turns", len(events))
			}
			e := <-events
			if e.Group != "team" || e.Subscription != "primary" || e.Model != "allowed" || e.Outcome != tc.outcome || (e.Usage != nil) != tc.hasUsage || (e.FirstToken > 0) != tc.hasFirstToken {
				t.Fatalf("unexpected event: %+v", e)
			}
			if tc.hasUsage && (e.Usage["input"] != 3 || e.Usage["output"] != 5 || e.Usage["cached_input"] != 1 || e.Usage["reasoning"] != 2) {
				t.Fatalf("unexpected usage: %v", e.Usage)
			}
		})
	}
}

func TestWebSocketCountsTurnsAndDisconnectSeparately(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"r1"}}`))
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"r1","usage":{"output_tokens":7}}}`))
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"r1","usage":{"output_tokens":7}}}`))
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"r2"}}`))
		_, _, _ = conn.ReadMessage()
	}))
	defer upstream.Close()
	events := make(chan metrics.Event, 8)
	server := httptest.NewServer(observedProxy(upstream, events))
	defer server.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	sendTurn := func() {
		t.Helper()
		if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"allowed"}`)); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, _, err := c.ReadMessage(); err != nil {
				t.Fatal(err)
			}
		}
	}
	sendTurn()
	sendTurn()
	c.Close()
	var collected []metrics.Event
	for len(collected) < 3 {
		select {
		case e := <-events:
			collected = append(collected, e)
		case <-time.After(2 * time.Second):
			t.Fatalf("missing records: %+v", collected)
		}
	}
	if !collected[0].Connection || collected[0].Outcome != "success" ||
		collected[1].Group != "team" || collected[1].Subscription != "primary" ||
		collected[2].Group != "team" || collected[2].Subscription != "primary" ||
		collected[1].Outcome != "success" || collected[1].Usage["output"] != 7 ||
		collected[2].Outcome != "canceled" || collected[2].Usage != nil || len(events) != 0 {
		t.Fatalf("unexpected records: %+v", collected)
	}
}

func TestHTTPCancellationCancelsUpstreamAndRecordsMissingUsage(t *testing.T) {
	for _, output := range []bool{false, true} {
		t.Run(map[bool]string{false: "before first output", true: "after partial output"}[output], func(t *testing.T) {
			arrived := make(chan struct{})
			first := make(chan struct{})
			canceled := make(chan struct{})
			release := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if output {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\n")
					w.(http.Flusher).Flush()
				}
				close(arrived)
				select {
				case <-r.Context().Done():
					close(canceled)
				case <-release:
				}
			}))
			defer upstream.Close()
			defer close(release)
			events := make(chan metrics.Event, 2)
			server := httptest.NewServer(observedProxy(upstream, events))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, "POST", server.URL+"/v1/responses", strings.NewReader(`{"model":"allowed"}`))
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				resp, err := server.Client().Do(req)
				if err != nil {
					return
				}
				defer resp.Body.Close()
				if output {
					var one [1]byte
					if _, err := io.ReadFull(resp.Body, one[:]); err == nil {
						close(first)
					}
				}
				_, _ = io.Copy(io.Discard, resp.Body)
			}()
			select {
			case <-arrived:
			case <-ctx.Done():
				t.Fatal("upstream not reached")
			}
			if output {
				select {
				case <-first:
				case <-ctx.Done():
					t.Fatal("client did not receive first output")
				}
			}
			cancel()
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Fatal("upstream canceled late")
			}
			<-done
			select {
			case e := <-events:
				if e.Outcome != "canceled" || e.Usage != nil || (e.FirstToken > 0) != output {
					t.Fatalf("unexpected record: %+v", e)
				}
			case <-time.After(time.Second):
				t.Fatal("missing canceled usage record")
			}
		})
	}
}

func TestUnboundedPoliciesDoNotPersistRequestLabels(t *testing.T) {
	for _, rule := range []string{"deny: [blocked]", "only: [{regex: 'free-.*'}]", ""} {
		var models interface{ Allows(string) bool }
		if rule != "" {
			var policyRule policy.ModelPolicy
			if err := yaml.Unmarshal([]byte(rule), &policyRule); err != nil {
				t.Fatal(err)
			}
			models = &policyRule
		}
		var event metrics.Event
		h := proxy.NewObservedRouter(func(_, path string) (proxy.Route, int) {
			return proxy.Route{Path: path, Models: models, ResponsesHTTPCompat: rule == "", Select: func(context.Context, http.Header) (proxy.Source, int) { return nil, 503 }}, 0
		}, "", func(_ context.Context, e metrics.Event) { event = e })
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"free-label","input":"test"}`)))
		if event.Model != "_unknown" {
			t.Errorf("%q retained untrusted label %q", rule, event.Model)
		}
	}
}

func TestCompatibilityRequestsAttributeSubscriptionUsage(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	for _, tc := range []struct{ path, body string }{
		{"/v1/responses", `{"model":"allowed","input":"hello"}`},
		{"/v1/chat/completions", `{"model":"allowed","messages":[{"role":"user","content":"hello"}]}`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			events := make(chan metrics.Event, 2)
			h := proxy.NewObservedRouter(func(_, path string) (proxy.Route, int) {
				return proxy.Route{Path: path, Target: target, ResponsesHTTPCompat: true, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return attributedSource{source{target}}, 0 }}, 0
			}, "", func(_ context.Context, e metrics.Event) { events <- e })
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body)))
			if w.Code != http.StatusOK {
				t.Fatalf("status %d: %s", w.Code, w.Body.String())
			}
			if len(events) != 1 {
				t.Fatalf("got %d events", len(events))
			}
			e := <-events
			if e.Group != "team" || e.Subscription != "primary" || e.Usage["input"] != 4 || e.Usage["output"] != 2 {
				t.Fatalf("event: %+v", e)
			}
		})
	}
}
