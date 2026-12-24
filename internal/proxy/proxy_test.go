package proxy_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/proxy"
)

type source struct{ endpoint *url.URL }

func (s source) Target(method, path string) (*url.URL, int) { return s.endpoint, 0 }
func (s source) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer upstream"}}, 1, nil
}
func (s source) Invalidate(uint64) {}

func TestForwardsWithoutClientCredentials(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if string(b) != `{"url":"http://localhost:8080"}` || r.Header.Get("Authorization") != "Bearer upstream" {
			t.Errorf("unexpected upstream request")
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "unchanged")
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL + "/target")
	h := proxy.New(source{u}, "")
	r := httptest.NewRequest(http.MethodPost, "/v1/responses?x=1", strings.NewReader(`{"url":"http://localhost:8080"}`))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusAccepted || w.Body.String() != "unchanged" {
		t.Fatalf("got %d %q", w.Code, w.Body.String())
	}
}

func TestOptionalClientAuthentication(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer upstream" || r.Header.Get("Proxy-Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("credential leak")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	for _, tc := range []struct {
		key, client string
		want        int
	}{
		{"", "", 204}, {"", "Bearer any", 204}, {"local", "", 401}, {"local", "Bearer wrong", 401}, {"local", "Bearer local", 204},
	} {
		r := httptest.NewRequest("POST", "/v1/responses", nil)
		if tc.client != "" {
			r.Header.Set("Authorization", tc.client)
		}
		r.Header.Set("Proxy-Authorization", "Bearer secret")
		r.Header.Set("Cookie", "secret=value")
		w := httptest.NewRecorder()
		proxy.New(source{u}, tc.key).ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("key %q client %q: got %d", tc.key, tc.client, w.Code)
		}
	}
	if calls != 3 {
		t.Fatalf("got %d upstream calls", calls)
	}
}

func TestPreservesRawQueryAndCompressedBytes(t *testing.T) {
	payload := []byte{0x1f, 0x8b, 0x08, 0x00, 0xff}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if string(b) != string(payload) || r.URL.RawQuery != "a=%2f&a=1+2" || r.Header.Get("Content-Encoding") != "gzip" {
			t.Error("request changed")
		}
		if r.Header.Get("X-Forwarded-Host") != "" || r.Header.Get("X-Real-Ip") != "" {
			t.Error("forwarding header leaked")
		}
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Set-Cookie", "secret=1")
		w.WriteHeader(429)
		_, _ = w.Write(payload)
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL + "/target")
	r := httptest.NewRequest("POST", "/v1/responses?a=%2f&a=1+2", strings.NewReader(string(payload)))
	r.Header.Set("Content-Encoding", "gzip")
	r.Header.Set("X-Forwarded-Host", "bad")
	r.Header.Set("X-Real-Ip", "bad")
	w := httptest.NewRecorder()
	proxy.New(source{u}, "").ServeHTTP(w, r)
	if w.Code != 429 || w.Body.String() != string(payload) || w.Header().Get("Content-Encoding") != "gzip" || w.Header().Get("Set-Cookie") != "" {
		t.Fatalf("unexpected response %d", w.Code)
	}
}

func TestStreamsImmediately(t *testing.T) {
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "first")
		w.(http.Flusher).Flush()
		<-release
		_, _ = io.WriteString(w, "second")
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.New(source{u}, ""))
	defer server.Close()
	res, err := http.Get(server.URL + "/v1/responses")
	if err != nil {
		close(release)
		t.Fatal(err)
	}
	defer res.Body.Close()
	first := make([]byte, 5)
	if _, err := io.ReadFull(res.Body, first); err != nil || string(first) != "first" {
		close(release)
		t.Fatalf("first chunk %q: %v", first, err)
	}
	close(release)
	rest, err := io.ReadAll(res.Body)
	if err != nil || string(rest) != "second" {
		t.Fatalf("rest %q: %v", rest, err)
	}
}

type invalidationSource struct {
	source
	invalidated atomic.Uint64
}

func (s *invalidationSource) Invalidate(generation uint64) { s.invalidated.Store(generation) }

func TestUnauthorizedResponseDoesNotReplay(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(401)
		_, _ = io.WriteString(w, "upstream")
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	s := &invalidationSource{source: source{u}}
	r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader("x"))
	r.Header.Set("Idempotency-Key", "synthetic")
	w := httptest.NewRecorder()
	proxy.New(s, "").ServeHTTP(w, r)
	if w.Code != 401 || w.Body.String() != "upstream" || calls.Load() != 1 || s.invalidated.Load() != 1 {
		t.Fatal("response was replayed, altered or failed to invalidate")
	}
}

func TestClientCancellationReachesUpstream(t *testing.T) {
	started, cancelled := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(cancelled)
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.New(source{u}, ""))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", server.URL+"/v1/responses", nil)
	done := make(chan struct{})
	go func() { defer close(done); _, _ = http.DefaultClient.Do(req) }()
	<-started
	cancel()
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream not cancelled")
	}
	<-done
}

func TestWebSocketUpgradeCarriesBytes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "websocket" {
			t.Error("upgrade lost")
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n")
		_ = rw.Flush()
		data := make([]byte, 3)
		_, _ = io.ReadFull(rw, data)
		_, _ = rw.Write(data)
		_ = rw.Flush()
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.New(source{u}, ""))
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "http://")
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	_, _ = fmt.Fprintf(conn, "GET /v1/responses HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n", addr)
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 101 {
		t.Fatalf("got %s", response.Status)
	}
	_, _ = conn.Write([]byte("abc"))
	data := make([]byte, 3)
	if _, err := io.ReadFull(reader, data); err != nil || string(data) != "abc" {
		t.Fatalf("got %q, %v", data, err)
	}
}

func TestCredentialHeadersAndTrailersAreRemoved(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "" {
			t.Error("local API key leaked")
		}
		if r.URL.RawQuery != "left=1;right=2" {
			t.Errorf("query changed: %q", r.URL.RawQuery)
		}
		w.Header().Add("Trailer", "Set-Cookie")
		w.Header().Add("Trailer", "X-Result")
		_, _ = io.WriteString(w, "payload")
		w.Header().Set("Set-Cookie", "secret=value")
		w.Header().Set("X-Result", "ok")
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.New(source{u}, ""))
	defer server.Close()
	req, _ := http.NewRequest("POST", server.URL+"/v1/responses?left=1;right=2", nil)
	req.Header.Set("X-Api-Key", "secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != 200 || res.Trailer.Get("Set-Cookie") != "" || res.Trailer.Get("X-Result") != "ok" {
		t.Fatalf("status %d trailers %v", res.StatusCode, res.Trailer)
	}
}

func TestRejectsNonWebsocketAndWrongRouteUpgrades(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream request") }))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	for _, tc := range []struct{ method, path, upgrade string }{{"GET", "/v1/models", "websocket"}, {"POST", "/v1/responses", "websocket"}, {"GET", "/v1/responses", "h2c"}} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Upgrade", tc.upgrade)
		w := httptest.NewRecorder()
		proxy.New(source{u}, "").ServeHTTP(w, r)
		if w.Code < 400 || w.Code >= 500 {
			t.Errorf("%s %s %s: %d", tc.method, tc.path, tc.upgrade, w.Code)
		}
	}
}
