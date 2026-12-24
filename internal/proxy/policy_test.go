package proxy_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/klauspost/compress/zstd"
)

type allowedModel string

func (a allowedModel) Allows(s string) bool { return s == string(a) }

func TestRouterEnforcesModelBeforeSelection(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(w, r.Body) }))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/responses")
	selected := 0
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { selected++; return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	for _, tc := range []struct {
		body   string
		status int
	}{{`{"model":"denied"}`, 403}, {`{"model":"allowed"}`, 200}} {
		resp, err := http.Post(server.URL+"/group/responses", "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("body %s: got %d", tc.body, resp.StatusCode)
		}
		if tc.status == 200 && string(body) != tc.body {
			t.Fatalf("body changed: %q", body)
		}
	}
	if selected != 1 {
		t.Fatalf("selected %d times", selected)
	}
}

func TestRouterRequestPolicyValidation(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(w, r.Body) }))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/responses")
	selected := 0
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses/compact", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { selected++; return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	for _, tc := range []struct {
		name, body, encoding string
		status               int
	}{
		{"missing", `{}`, "", 400}, {"duplicate", `{"model":"allowed","model":"denied"}`, "", 400}, {"null", `{"model":null}`, "", 400}, {"invalid", `{"model":"allowed"} {}`, "", 400}, {"encoding", `{"model":"allowed"}`, "br", 415}, {"gzip corrupt", "broken", "gzip", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest("POST", server.URL, strings.NewReader(tc.body))
			if tc.encoding != "" {
				req.Header.Set("Content-Encoding", tc.encoding)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("got %d want %d", resp.StatusCode, tc.status)
			}
		})
	}
	if selected != 0 {
		t.Fatalf("selected %d times", selected)
	}
}

func TestRouterPreservesCompressedRequests(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(w, r.Body) }))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	body := []byte(`{"model":"allowed","prompt":"test"}`)
	for _, encoding := range []string{"gzip", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			var compressed bytes.Buffer
			if encoding == "gzip" {
				w := gzip.NewWriter(&compressed)
				_, _ = w.Write(body)
				_ = w.Close()
			} else {
				w, err := zstd.NewWriter(&compressed)
				if err != nil {
					t.Fatal(err)
				}
				_, _ = w.Write(body)
				_ = w.Close()
			}
			original := append([]byte(nil), compressed.Bytes()...)
			req, _ := http.NewRequest("POST", server.URL, bytes.NewReader(original))
			req.Header.Set("Content-Encoding", encoding)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			got, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != 200 || !bytes.Equal(got, original) {
				t.Fatalf("status %d or bytes changed", resp.StatusCode)
			}
		})
	}
}

func TestRouterRejectsOversizeDecodedBody(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1/responses")
	selected := false
	server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/responses", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { selected = true; return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	for _, encoding := range []string{"gzip", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			var compressed bytes.Buffer
			var writer io.WriteCloser
			if encoding == "gzip" {
				writer = gzip.NewWriter(&compressed)
			} else {
				var err error
				writer, err = zstd.NewWriter(&compressed)
				if err != nil {
					t.Fatal(err)
				}
			}
			chunk := bytes.Repeat([]byte("a"), 1<<20)
			for i := 0; i < 65; i++ {
				if _, err := writer.Write(chunk); err != nil {
					t.Fatal(err)
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			req, _ := http.NewRequest("POST", server.URL, bytes.NewReader(compressed.Bytes()))
			req.Header.Set("Content-Encoding", encoding)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 413 {
				t.Fatalf("got %d", resp.StatusCode)
			}
		})
	}
	if selected {
		t.Fatal("selected a source")
	}
}
