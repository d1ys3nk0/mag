package proxy

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/policy"
)

func TestModelGrantNarrowsDiscoveryAndDispatch(t *testing.T) {
	h := NewRouter(func(_, path string) (Route, int) {
		return Route{Path: path, GroupAPI: true, Models: &policy.ModelPolicy{
			Only: []policy.ModelPattern{{Literal: "allowed"}, {Literal: "other"}},
		}, Local: map[string]Endpoint{
			"allowed": {Model: config.Model{}},
			"other":   {Model: config.Model{}},
		}}, 0
	}, "")
	for _, tc := range []struct {
		method, path, body string
		want               int
		visible            bool
	}{
		{"GET", "/v1/models", "", 200, true},
		{"POST", "/v1/responses", `{"model":"other"}`, 403, false},
		{"POST", "/v1/responses", `{"model":"outside"}`, 403, false},
		{"POST", "/v1/responses", `{"model":"allowed","Model":"other"}`, 400, false},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, WithModelGrant(r, []string{"allowed", "outside"}))
		if w.Code != tc.want {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.body, w.Code, tc.want)
		}
		if tc.visible && (!strings.Contains(w.Body.String(), "allowed") || strings.Contains(w.Body.String(), "other") || strings.Contains(w.Body.String(), "outside")) {
			t.Errorf("unexpected discovery response %s", w.Body.String())
		}
	}
}
