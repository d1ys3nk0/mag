package proxy_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/gorilla/websocket"
)

type unavailableSource struct {
	source
	notifications atomic.Int32
}

func (s *unavailableSource) Unavailable() { s.notifications.Add(1) }

func TestUpstreamFailuresNotifySelectedSource(t *testing.T) {
	for _, code := range []int{429, 500} {
		for _, ws := range []bool{false, true} {
			t.Run(http.StatusText(code)+map[bool]string{true: "-websocket", false: "-http"}[ws], func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(code)
					_, _ = io.WriteString(w, "synthetic failure")
				}))
				defer upstream.Close()
				target, _ := url.Parse(upstream.URL)
				s := &unavailableSource{source: source{target}}
				server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
					return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return s, 0 }}, 0
				}, ""))
				defer server.Close()
				var resp *http.Response
				var err error
				if ws {
					_, resp, err = websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
					if err == nil {
						t.Fatal("expected failed upgrade")
					}
				} else {
					resp, err = http.Post(server.URL, "application/json", strings.NewReader(`{"model":"allowed"}`))
					if err != nil {
						t.Fatal(err)
					}
				}
				defer resp.Body.Close()
				body, _ := io.ReadAll(resp.Body)
				if resp.StatusCode != code || string(body) != "synthetic failure" {
					t.Fatalf("response %d %q", resp.StatusCode, body)
				}
				if got := s.notifications.Load(); got != 1 {
					t.Fatalf("notifications %d", got)
				}
			})
		}
	}
}

func TestTransportFailureNotifiesButDeniedAndCanceledRequestsDoNot(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	target, _ := url.Parse(dead.URL)
	dead.Close()
	for _, ws := range []bool{false, true} {
		t.Run(map[bool]string{true: "websocket", false: "http"}[ws], func(t *testing.T) {
			s := &unavailableSource{source: source{target}}
			server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
				return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return s, 0 }}, 0
			}, ""))
			defer server.Close()
			resp, err := http.Post(server.URL, "application/json", strings.NewReader(`{"model":"denied"}`))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 403 || s.notifications.Load() != 0 {
				t.Fatal("denied request notified source")
			}
			if ws {
				_, resp, err = websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
				if err == nil {
					t.Fatal("expected failed upgrade")
				}
			} else {
				resp, err = http.Post(server.URL, "application/json", strings.NewReader(`{"model":"allowed"}`))
				if err != nil {
					t.Fatal(err)
				}
			}
			resp.Body.Close()
			if resp.StatusCode != 502 || s.notifications.Load() != 1 {
				t.Fatalf("status %d notifications %d", resp.StatusCode, s.notifications.Load())
			}
		})
	}
	started := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
	}))
	defer upstream.Close()
	target, _ = url.Parse(upstream.URL)
	s := &unavailableSource{source: source{target}}
	handler := proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return s, 0 }}, 0
	}, "")
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", "/v1/responses", strings.NewReader(`{"model":"allowed"}`))
	done := make(chan struct{})
	go func() { defer close(done); handler.ServeHTTP(httptest.NewRecorder(), req) }()
	<-started
	cancel()
	<-done
	if s.notifications.Load() != 0 {
		t.Fatal("caller cancellation notified source")
	}
}
