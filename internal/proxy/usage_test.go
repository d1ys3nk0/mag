package proxy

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
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
	"github.com/gorilla/websocket"
)

func TestEmbeddingTextCountIncludesPretokenizedInputs(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  float64
	}{
		{`{"input":[101,202]}`, 1},
		{`{"input":[[101,202],[303]]}`, 2},
		{`{"input":["a","b"]}`, 2},
	} {
		got, known := embeddingTexts([]byte(tc.input))
		if !known || got != tc.want {
			t.Errorf("%s: text count = %v, known = %v, want %v", tc.input, got, known, tc.want)
		}
	}
}

func TestUsageCheckFailureReturnsServiceUnavailableBeforeSubmission(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store, err := usage.Open(t.Context(), db, config.DefaultUsageConfig())
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("initialize closed usage store: open %v, close %v", err, closeErr)
	}
	handler := NewUsageRouter(func(string, string) (Route, int) {
		return Route{Path: "/v1/responses", Select: func(context.Context, http.Header) (Source, int) {
			t.Error("selected upstream while mandatory admission was unavailable")
			return nil, http.StatusBadGateway
		}}, 0
	}, nil, nil, false, store)
	r := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"requested:model"}`))
	r = r.WithContext(WithUsageSubject(r.Context(), usage.Subject{UserID: "u", KeyID: "k", BudgetID: "b"}))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503: %s", w.Code, w.Body)
	}
}

type usageTestSource struct{ target *url.URL }

func (s usageTestSource) Target(string, string) (*url.URL, int) { return s.target, 0 }
func (usageTestSource) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer synthetic"}}, 0, nil
}
func (usageTestSource) Invalidate(uint64) {}

func TestUsageLimitPreventsForwardingHTTPAndWebSocketTurns(t *testing.T) {
	for _, transport := range []string{"http", "websocket"} {
		t.Run(transport, func(t *testing.T) {
			t.Setenv("MAG_DATABASE_URL", "")
			ctx := t.Context()
			db, err := state.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			cfg := config.DefaultUsageConfig()
			store, err := usage.Open(ctx, db, cfg)
			if err != nil {
				t.Fatal(err)
			}
			subject := usage.Subject{UserID: "test-user", KeyID: "test-key", BudgetID: "test-budget"}
			_, err = store.Set(ctx, usage.Limit{UserID: subject.UserID, Model: "requested:model", Unit: "total_uncached", Period: "daily", Maximum: 8})
			if err != nil {
				t.Fatal(err)
			}
			const terminal = `{"type":"response.completed","response":{"id":"fixture","model":"provider-alias","usage":{"input_tokens":10,"output_tokens":5,"input_tokens_details":{"cached_tokens":7},"output_tokens_details":{"reasoning_tokens":2}}}}`
			var forwarded atomic.Int64
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if transport == "http" {
					forwarded.Add(1)
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprintf(w, "data: %s\n\ndata: %s\n\n", terminal, terminal)
					return
				}
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				for {
					if _, _, err := conn.ReadMessage(); err != nil {
						return
					}
					forwarded.Add(1)
					for range 2 {
						if err := conn.WriteMessage(websocket.TextMessage, []byte(terminal)); err != nil {
							return
						}
					}
				}
			}))
			defer upstream.Close()
			target, err := url.Parse(upstream.URL)
			if err != nil {
				t.Fatal(err)
			}
			record := func(_ context.Context, e metrics.Event) {
				if e.Connection {
					return
				}
				err := store.Record(ctx, usage.Request{ID: usage.NewID(), Subject: subject, Model: e.RequestedModel, Started: e.Started}, UsageMeasurement(e))
				if err != nil {
					t.Error(err)
				}
			}
			handler := NewUsageRouter(func(string, string) (Route, int) {
				return Route{Path: "/v1/responses", Target: target, Select: func(context.Context, http.Header) (Source, int) {
					return usageTestSource{target}, 0
				}}, 0
			}, record, nil, false, store)
			assertDenied := func(body []byte) {
				t.Helper()
				var failure struct {
					Status int
					Limit  struct {
						Used  float64
						Model string
					}
				}
				if err := json.Unmarshal(body, &failure); err != nil || failure.Status != 429 ||
					failure.Limit.Used != 8 || failure.Limit.Model != "requested:model" {
					t.Fatalf("unexpected usage error: %s (%v)", body, err)
				}
			}
			switch transport {
			case "http":
				for _, expected := range []int{200, 429} {
					r := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"requested:model"}`))
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, r.WithContext(WithUsageSubject(r.Context(), subject)))
					if w.Code != expected {
						t.Fatalf("status = %d, want %d: %s", w.Code, expected, w.Body)
					}
					if expected == 429 {
						if w.Header().Get("Retry-After") == "" {
							t.Fatal("calendar limit lacks Retry-After")
						}
						assertDenied(w.Body.Bytes())
					}
				}
			case "websocket":
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					handler.ServeHTTP(w, r.WithContext(WithUsageSubject(r.Context(), subject)))
				}))
				defer server.Close()
				conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				turn := []byte(`{"type":"response.create","model":"requested:model"}`)
				if err := conn.WriteMessage(websocket.TextMessage, turn); err != nil {
					t.Fatal(err)
				}
				for range 2 {
					if _, body, err := conn.ReadMessage(); err != nil || string(body) != terminal {
						t.Fatalf("expected forwarded completion, got %s (%v)", body, err)
					}
				}
				if err := conn.WriteMessage(websocket.TextMessage, turn); err != nil {
					t.Fatal(err)
				}
				_, body, err := conn.ReadMessage()
				if err != nil {
					t.Fatal(err)
				}
				assertDenied(body)
			}
			if forwarded.Load() != 1 {
				t.Fatalf("upstream saw %d accepted turns", forwarded.Load())
			}
			report, err := store.Report(ctx, subject, "daily", time.Now(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if report.Usage.Requests != 2 || report.Usage.Outcomes["denied"] != 1 ||
				report.Usage.Units["total"] != 15 || report.Usage.Units["reasoning"] != 2 {
				t.Fatalf("unexpected usage: %+v", report.Usage)
			}
		})
	}
}

func TestStreamingUsageEnforcedBeforeUpstreamEOF(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	ctx := t.Context()
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := usage.Open(ctx, db, config.DefaultUsageConfig())
	if err != nil {
		t.Fatal(err)
	}
	subject := usage.Subject{UserID: "u", KeyID: "k", BudgetID: "b"}
	if _, err := store.Set(ctx, usage.Limit{UserID: "u", Model: "m", Unit: "output", Period: "daily", Maximum: 5}); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":2,\"output_tokens\":5}}}\n\n")
		w.(http.Flusher).Flush()
		<-release
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	record := func(c context.Context, e metrics.Event) {
		if err := store.Record(ctx, usage.Request{ID: UsageRequestID(c), Subject: subject, Model: e.RequestedModel, Started: e.Started}, UsageMeasurement(e)); err != nil {
			t.Error(err)
		}
	}
	finished := make(chan metrics.Event, 2)
	finalRecord := func(c context.Context, e metrics.Event) { record(c, e); finished <- e }
	handler := NewUsageRouter(func(string, string) (Route, int) {
		return Route{Path: "/v1/responses", Target: target, Select: func(context.Context, http.Header) (Source, int) { return usageTestSource{target}, 0 }}, 0
	}, finalRecord, record, false, store)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(WithUsageSubject(r.Context(), subject)))
	}))
	defer server.Close()
	request := func() *http.Response {
		r, err := http.Post(server.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"m"}`))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	first := request()
	reader := bufio.NewReader(first.Body)
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	second := request()
	second.Body.Close()
	if second.StatusCode != http.StatusTooManyRequests {
		close(release)
		t.Fatalf("status before EOF = %d, want 429", second.StatusCode)
	}
	close(release)
	io.Copy(io.Discard, reader)
	first.Body.Close()
	var completed metrics.Event
	for range 2 {
		e := <-finished
		if e.Outcome == "success" {
			completed = e
		}
	}
	if completed.BytesIn == 0 || completed.BytesOut == 0 {
		t.Fatalf("missing final byte counts: %+v", completed)
	}
	report, err := store.Report(ctx, subject, "daily", time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.Usage.Requests != 2 || report.Usage.Units["output"] != 5 {
		t.Fatalf("usage after EOF: %+v", report.Usage)
	}
}
