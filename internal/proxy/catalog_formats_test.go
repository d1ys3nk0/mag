package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/config"
)

func TestCatalogFormatByClient(t *testing.T) {
	for _, tc := range []struct{ query, want string }{{"", `"data"`}, {"?client_version=1", `"models"`}} {
		resp := &http.Response{Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"models":[{"slug":"chat"}]}`))}
		req := httptest.NewRequest("GET", "/v1/models"+tc.query, nil)
		if err := formatCatalog(resp, req, Route{}); err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		if !strings.Contains(string(body), tc.want) {
			t.Fatalf("got %s", body)
		}
	}
}

func TestLocalDiscoveryFiltersNonChat(t *testing.T) {
	route := Route{Local: map[string]Endpoint{
		"chat":   {Model: config.Model{ContextWindow: 100}},
		"embed":  {Model: config.Model{Type: "embedding"}},
		"speech": {Model: config.Model{Type: "transcription"}},
	}}
	for _, tc := range []struct {
		query        string
		want, absent []string
	}{
		{"", []string{`"data"`, `"chat"`}, []string{`"embed"`, `"speech"`}},
		{"?type=all", []string{`"data"`, `"chat"`, `"embed"`, `"speech"`}, nil},
		{"?client_version=1", []string{`"models"`, `"chat"`}, []string{`"embed"`, `"speech"`}},
		{"?client_version=1&type=all", []string{`"models"`, `"chat"`, `"embed"`, `"speech"`}, nil},
	} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/v1/models"+tc.query, nil)
		(&handler{}).discover(w, req, route)
		body := w.Body.String()
		for _, want := range tc.want {
			if !strings.Contains(body, want) {
				t.Fatalf("%s missing %s: %s", tc.query, want, body)
			}
		}
		for _, absent := range tc.absent {
			if strings.Contains(body, absent) {
				t.Fatalf("%s includes %s: %s", tc.query, absent, body)
			}
		}
	}
}

func TestCodexUpstreamCatalogVersion(t *testing.T) {
	for _, tc := range []struct {
		name, query, format, version string
		mixed                        bool
	}{
		{"OpenAI", "?type=all", `"data"`, "0.179.0", false},
		{"Codex", "?client_version=0.178.0&type=all", `"models"`, "0.178.0", false},
		{"mixed OpenAI", "?type=all", `"data"`, "0.179.0", true},
		{"mixed Codex", "?client_version=0.178.0&type=all", `"models"`, "0.178.0", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("client_version") != tc.version || r.URL.Query().Has("type") {
					http.Error(w, "invalid upstream catalog query", http.StatusBadRequest)
					return
				}
				_, _ = io.WriteString(w, `{"models":[{"slug":"fixture"}]}`)
			}))
			defer upstream.Close()
			target, err := url.Parse(upstream.URL + "/backend-api/codex/models")
			if err != nil {
				t.Fatal(err)
			}
			var local map[string]Endpoint
			if tc.mixed {
				local = map[string]Endpoint{}
			}
			h := newRouter(func(_, _ string) (Route, int) {
				return Route{
					GroupAPI: true, Path: "/v1/models", Target: target, Local: local, Models: allowAllModels{},
					Select: func(context.Context, http.Header) (Source, int) { return catalogFixtureSource{target}, 0 },
				}, 0
			}, "", nil, false)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/default/v1/models"+tc.query, nil))
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), tc.format) ||
				!strings.Contains(w.Body.String(), "fixture") {
				t.Fatalf("got %d %s", w.Code, w.Body)
			}
		})
	}
}

type catalogFixtureSource struct{ target *url.URL }

func (s catalogFixtureSource) Target(string, string) (*url.URL, int) { return s.target, 0 }
func (catalogFixtureSource) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer fixture"}}, 1, nil
}
func (catalogFixtureSource) Invalidate(uint64) {}
