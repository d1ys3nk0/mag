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

	"github.com/d1ys3nk0/stp/internal/proxy"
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
