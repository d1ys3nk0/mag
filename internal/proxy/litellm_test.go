package proxy_test

import (
	"bufio"
	"bytes"
	"compress/gzip"

	"context"
	"encoding/json"
	"fmt"
	"github.com/klauspost/compress/zstd"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/proxy"
)

func TestLiteLLMCompatibilityNormalizesAndAggregates(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body["stream"] != true || body["store"] != false || body["instructions"] != " " || body["service_tier"] != "priority" {
			t.Errorf("request: %#v", body)
		}
		if body["reasoning"] == nil || body["tools"] == nil || !strings.Contains(fmt.Sprint(body["include"]), "reasoning.encrypted_content") {
			t.Errorf("missing supported fields: %#v", body)
		}
		if _, ok := body["input"].([]any); !ok {
			t.Errorf("input: %#v", body["input"])
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"name\":\"lookup\"}}\n\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"output\":[],\"usage\":{\"output_tokens\":2}}}\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	events := make(chan metrics.Event, 1)
	server := httptest.NewServer(proxy.NewObservedRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, LiteLLMCompat: true, Models: allowedModel("m"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, "", func(_ context.Context, e metrics.Event) { events <- e }))
	defer server.Close()
	resp, err := http.Post(server.URL, "application/json", strings.NewReader(`{"model":"m","input":"hello","service_tier":"fast","reasoning":{"effort":"high"},"tools":[{"type":"function","name":"lookup"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !strings.Contains(string(b), `"function_call"`) || !strings.Contains(string(b), `"output_tokens":2`) {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
	select {
	case event := <-events:
		if event.Model != "m" || event.Usage["output"] != 2 || event.Outcome != "error" {
			t.Fatalf("metrics: %#v", event)
		}
	default:
		t.Fatal("missing metrics event")
	}
}

func TestLiteLLMCompatibilityStreamsAndSanitizes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"private-secret\"}}}\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, LiteLLMCompat: true, Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	for _, tc := range []struct {
		stream bool
		status int
	}{{true, 200}, {false, 502}} {
		body := `{"model":"m","input":[],"stream":` + strconv.FormatBool(tc.stream) + `}`
		resp, err := http.Post(server.URL, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status || strings.Contains(string(b), "private-secret") || (tc.stream && !strings.Contains(string(b), "Upstream request failed")) {
			t.Fatalf("%d %s", resp.StatusCode, b)
		}
	}
}

func TestLiteLLMCompatibilityRedactsHTTPErrorAndRetainsRetry(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "12")
		http.Error(w, "private-secret", http.StatusTooManyRequests)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, LiteLLMCompat: true, Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	resp, err := http.Post(server.URL, "application/json", strings.NewReader(`{"model":"m"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "12" || strings.Contains(string(b), "private-secret") {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

func TestLiteLLMStreamDeliversBeforeUpstreamCompletes(t *testing.T) {
	release := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n")
		w.(http.Flusher).Flush()
		<-release
	}))
	defer func() { close(release); upstream.Close() }()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, LiteLLMCompat: true, Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", server.URL, strings.NewReader(`{"model":"m","stream":true}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.Contains(line, "hello") {
		t.Fatalf("line %q: %v", line, err)
	}
}

func TestLiteLLMCompressedRequest(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Header.Get("Content-Encoding") != "" || json.NewDecoder(r.Body).Decode(&body) != nil || body["stream"] != true {
			t.Error("request was not normalized")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"output\":[]}}\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, LiteLLMCompat: true, Models: allowedModel("m"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	for _, encoding := range []string{"gzip", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			var b bytes.Buffer
			var w io.WriteCloser
			if encoding == "gzip" {
				w = gzip.NewWriter(&b)
			} else {
				w, _ = zstd.NewWriter(&b)
			}
			w.Write([]byte(`{"model":"m","input":"hello"}`))
			w.Close()
			req, _ := http.NewRequest("POST", server.URL, &b)
			req.Header.Set("Content-Encoding", encoding)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("status %d", resp.StatusCode)
			}
		})
	}
}

func TestLiteLLMInvalidStreamReturnsJSON(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {}\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, LiteLLMCompat: true, Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	resp, err := http.Post(server.URL, "application/json", strings.NewReader(`{"model":"m"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body map[string]any
	if resp.StatusCode != 502 || json.NewDecoder(resp.Body).Decode(&body) != nil || body["error"] == nil {
		t.Fatalf("expected structured 502, got %d", resp.StatusCode)
	}
}

func TestLiteLLMRejectsWebSocketBeforeSelection(t *testing.T) {
	selected := false
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: &url.URL{Scheme: "http", Host: "localhost"}, LiteLLMCompat: true, Select: func(context.Context, http.Header) (proxy.Source, int) { selected = true; return nil, 0 }}, 0
	}, ""))
	defer server.Close()
	req, _ := http.NewRequest("GET", server.URL, nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || selected {
		t.Fatalf("status %d selected %v", resp.StatusCode, selected)
	}
}
