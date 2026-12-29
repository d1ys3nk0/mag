package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/config"
)

func TestCatalogFormatByClient(t *testing.T) {
	for _, tc := range []struct{ query, want string }{{"", `"data"`}, {"?client_version=1", `"models"`}} {
		resp := &http.Response{Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"models":[{"slug":"chat"}]}`))}
		req := httptest.NewRequest("GET", "/v1/models"+tc.query, nil)
		if err := formatCatalog(resp, req, nil); err != nil {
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
