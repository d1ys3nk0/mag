package proxy_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/gorilla/websocket"
)

func TestRestrictedWebSocketRejectsDeniedModel(t *testing.T) {
	got := make(chan string, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			got <- string(data)
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/responses")
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	c, _, err := (&websocket.Dialer{WriteBufferSize: 32}).Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/group/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"allowed","padding":"`+strings.Repeat("a", 200)+`"}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatal("allowed message not forwarded")
	}
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"denied"}`)); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	_, _, err = c.ReadMessage()
	if !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatalf("expected policy close, got %v", err)
	}
	select {
	case msg := <-got:
		t.Fatalf("denied message forwarded: %s", msg)
	default:
	}
}

func TestRestrictedWebSocketPreservesUpstreamError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("synthetic upstream error"))
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	_, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err == nil || resp == nil {
		t.Fatalf("expected upstream rejection, got %v", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 429 || string(data) != "synthetic upstream error" {
		t.Fatalf("got %d %q", resp.StatusCode, data)
	}
}

func TestRestrictedWebSocketRejectsOversizeMessage(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		_, _, _ = c.ReadMessage()
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	writer, err := c.NextWriter(websocket.TextMessage)
	if err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 1<<20)
	for i := 0; i < 65; i++ {
		if _, err = writer.Write(chunk); err != nil {
			break
		}
	}
	_ = writer.Close()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, _, err = c.ReadMessage()
	if !websocket.IsCloseError(err, websocket.CloseMessageTooBig) {
		t.Fatalf("expected close 1009, got %v", err)
	}
}

func TestRestrictedWebSocketRelaysControlFrames(t *testing.T) {
	pong := make(chan string, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		c.SetPongHandler(func(s string) error { pong <- s; return nil })
		_ = c.WriteControl(websocket.PingMessage, []byte("synthetic-ping"), time.Now().Add(time.Second))
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done := make(chan struct{})
	go func() { defer close(done); _, _, _ = c.ReadMessage() }()
	select {
	case got := <-pong:
		if got != "synthetic-ping" {
			t.Fatalf("pong %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pong was not relayed")
	}
	_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	_ = c.Close()
	<-done
}

func TestIdleWebSocketsStopOnServerContextCancellation(t *testing.T) {
	for _, restricted := range []bool{false, true} {
		t.Run(fmt.Sprint(restricted), func(t *testing.T) {
			upstreamClosed := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				defer close(upstreamClosed)
				_, _, _ = c.ReadMessage()
			}))
			defer upstream.Close()
			target, _ := url.Parse(upstream.URL)
			var models interface{ Allows(string) bool }
			if restricted {
				models = allowedModel("allowed")
			}
			handler := proxy.NewRouter(func(string, string) (proxy.Route, int) {
				return proxy.Route{Path: "/v1/responses", Target: target, Models: models, Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
			}, "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { defer close(done); handler.ServeHTTP(w, r) }))
			server.Config.BaseContext = func(net.Listener) context.Context { return ctx }
			server.Start()
			defer server.Close()
			c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("handler did not stop")
			}
			select {
			case <-upstreamClosed:
			case <-time.After(time.Second):
				t.Fatal("upstream did not close")
			}
			_ = c.SetReadDeadline(time.Now().Add(time.Second))
			if _, _, err := c.ReadMessage(); err == nil {
				t.Fatal("client connection remained open")
			}
		})
	}
}

func TestRestrictedCancellationClosesHeldUpgrade(t *testing.T) {
	entered, closed := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(closed)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	handler := proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	returned := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(returned)
		handler.ServeHTTP(w, r.WithContext(ctx))
	}))
	defer server.Close()
	go func() {
		c, response, _ := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
		if response != nil {
			response.Body.Close()
		}
		if c != nil {
			c.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not receive the upgrade")
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy waited on upstream upgrade after cancellation")
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream upgrade connection remained open")
	}
}

func TestDeferredWebSocketSelectsFromPrewarm(t *testing.T) {
	const payload = `{"type":"response.create", "model":"allowed","generate":false,"client_metadata":{"thread_id":"thread","session_id":"session"}}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		kind, data, err := c.ReadMessage()
		if err != nil || string(data) != payload {
			t.Error("original prewarm did not arrive")
			return
		}
		_ = c.WriteMessage(kind, data)
		_, _, err = c.ReadMessage()
		if err == nil {
			t.Error("unexpected second message upstream")
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/responses")
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), DeferredWebSocket: true, Select: func(ctx context.Context, headers http.Header) (proxy.Source, int) {
			if headers.Get("Thread-Id") != "thread" || headers.Get("Session-Id") != "session" {
				return nil, http.StatusBadRequest
			}
			return source{target}, 0
		}}, 0
	}, ""))
	defer server.Close()
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/group/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err := client.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
		t.Fatal(err)
	}
	if _, data, err := client.ReadMessage(); err != nil || string(data) != payload {
		t.Fatalf("prewarm relay failed: %v", err)
	}
	conflict := strings.Replace(payload, `"thread"`, `"different"`, 1)
	if err := client.WriteMessage(websocket.TextMessage, []byte(conflict)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.ReadMessage(); !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatalf("expected identity conflict close: %v", err)
	}
}

func TestDeferredWebSocketCancellationBeforeSelection(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1/responses")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan struct{})
	handler := proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{
			Path: "/v1/responses", Target: target, DeferredWebSocket: true,
			Select: func(context.Context, http.Header) (proxy.Source, int) {
				t.Error("selected a subscription before receiving a valid first frame")
				return nil, http.StatusBadRequest
			},
		}, 0
	}, "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		handler.ServeHTTP(w, r.WithContext(ctx))
	}))
	defer server.Close()
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/group/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	cancel()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("canceled first-frame wait blocked handler completion")
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := client.ReadMessage(); err == nil {
		t.Fatal("canceled downstream socket remained open")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal("handler finished before the downstream socket closed")
	}
}

func TestDeferredWebSocketRejectsInvalidInitialFrameBeforeSelection(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1/responses")
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{
			Path: "/v1/responses", Target: target, DeferredWebSocket: true, Models: allowedModel("allowed"),
			Select: func(context.Context, http.Header) (proxy.Source, int) {
				t.Error("selected a subscription for a rejected frame")
				return nil, http.StatusBadRequest
			},
		}, 0
	}, ""))
	defer server.Close()
	for _, tc := range []struct{ name, payload string }{
		{"missing identity", `{"type":"response.create","model":"allowed"}`},
		{"duplicate metadata", `{"type":"response.create","model":"allowed","client_metadata":{"thread_id":"a"},"client_metadata":{"thread_id":"a"}}`},
		{"duplicate thread", `{"type":"response.create","model":"allowed","client_metadata":{"thread_id":"a","thread_id":"b"}}`},
		{"denied model", `{"type":"response.create","model":"denied","client_metadata":{"thread_id":"a"}}`},
		{"wrong type", `{"type":"response.cancel","model":"allowed","client_metadata":{"thread_id":"a"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/group/v1/responses", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			_ = client.SetReadDeadline(time.Now().Add(time.Second))
			if err := client.WriteMessage(websocket.TextMessage, []byte(tc.payload)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := client.ReadMessage(); !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
				t.Fatalf("expected policy close: %v", err)
			}
		})
	}
}

func TestDeferredWebSocketHandlesPeerCloseWhileSelecting(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1/responses")
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{
			Path: "/v1/responses", Target: target, DeferredWebSocket: true,
			Select: func(ctx context.Context, h http.Header) (proxy.Source, int) {
				close(started)
				select {
				case <-ctx.Done():
					close(canceled)
				case <-release:
				}
				return nil, http.StatusServiceUnavailable
			},
		}, 0
	}, ""))
	defer server.Close()
	defer close(release)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/pool/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","client_metadata":{"thread_id":"thread"}}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("selector did not start")
	}
	_ = client.Close()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("selector did not observe downstream socket closure")
	}
}

func TestDeferredWebSocketClosesWhileSelectorFinishes(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1/responses")
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	handler := proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{
			Path: "/v1/responses", Target: target, DeferredWebSocket: true,
			Select: func(ctx context.Context, h http.Header) (proxy.Source, int) {
				close(started)
				<-release // Model an OAuth rotation that must finish durably.
				return source{target}, 0
			},
		}, 0
	}, "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	defer close(release)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/pool/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = client.SetReadDeadline(time.Now().Add(7 * time.Second))
	if err := client.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","client_metadata":{"thread_id":"thread"}}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("selector did not start")
	}
	if _, _, err := client.ReadMessage(); err == nil {
		t.Fatal("late selection did not close the client")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal("selector outlived the MAG client deadline")
	}
	select {
	case <-finished:
		t.Fatal("handler finished before the selector returned")
	default:
	}
}

func TestDeferredWebSocketPreservesUpstreamClose(t *testing.T) {
	const reason = "synthetic provider overload"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseTryAgainLater, reason), time.Now().Add(time.Second))
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/responses")
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{
			Path: "/v1/responses", Target: target, DeferredWebSocket: true,
			Select: func(ctx context.Context, headers http.Header) (proxy.Source, int) {
				return source{target}, 0
			},
		}, 0
	}, ""))
	defer server.Close()
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/pool/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if err := client.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","client_metadata":{"thread_id":"thread"}}`)); err != nil {
		t.Fatal(err)
	}
	_, _, err = client.ReadMessage()
	closeErr, ok := err.(*websocket.CloseError)
	if !ok || closeErr.Code != websocket.CloseTryAgainLater || closeErr.Text != reason {
		t.Fatalf("unexpected downstream close: %v", err)
	}
}
