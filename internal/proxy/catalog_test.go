package proxy_test

import (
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

func TestRestrictedCatalogFiltersAndFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		body, want string
		status     int
	}{
		{`{"models":[{"slug":"allowed"},{"slug":"denied"}],"version":1}`, `"slug":"allowed"`, 200},
		{`{"data":[{"id":"allowed"},{"id":"denied"}],"object":"list"}`, `"id":"allowed"`, 200},
		{`{"models":[{"slug":"allowed"},{}]}`, ``, 502},
	} {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) }))
		target, _ := url.Parse(upstream.URL)
		server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
			return proxy.Route{Path: "/v1/models", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
		}, ""))
		resp, err := http.Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		server.Close()
		upstream.Close()
		if resp.StatusCode != tc.status || (tc.want != "" && (!strings.Contains(string(body), tc.want) || strings.Contains(string(body), "denied"))) {
			t.Fatalf("got %d %s", resp.StatusCode, body)
		}
	}
}

func TestRestrictedCatalogCompressedAndUpstreamErrors(t *testing.T) {
	for _, encoding := range []string{"gzip", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", encoding)
				w.Header().Set("ETag", "stale")
				var writer io.WriteCloser
				if encoding == "gzip" {
					writer = gzip.NewWriter(w)
				} else {
					writer, _ = zstd.NewWriter(w)
				}
				_, _ = io.WriteString(writer, `{"models":[{"slug":"allowed"},{"slug":"denied"}],"version":1}`)
				_ = writer.Close()
			}))
			defer upstream.Close()
			target, _ := url.Parse(upstream.URL)
			server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
				return proxy.Route{Path: "/v1/models", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
			}, ""))
			defer server.Close()
			resp, err := http.Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 || strings.Contains(string(body), "denied") || !strings.Contains(string(body), `"version":1`) || resp.Header.Get("ETag") != "" {
				t.Fatalf("got %d %s %v", resp.StatusCode, body, resp.Header)
			}
		})
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	server := httptest.NewServer(proxy.NewRouter(func(string, string) (proxy.Route, int) {
		return proxy.Route{Path: "/v1/models", Target: target, Models: allowedModel("allowed"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{target}, 0 }}, 0
	}, ""))
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}
