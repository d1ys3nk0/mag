package chatgpt

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/proxy"
)

// loopbackClient retains the provider's actual routing and identity rules,
// redirecting only the network connection to the test server.
type loopbackClient struct {
	*Client
	origin *url.URL
}

func (c loopbackClient) Target(method, path string) (*url.URL, int) {
	dst, code := c.Client.Target(method, path)
	if code != 0 {
		return nil, code
	}
	if dst.Scheme != "https" || dst.Host != "chatgpt.com" {
		return nil, http.StatusBadGateway
	}
	dst.Scheme, dst.Host = c.origin.Scheme, c.origin.Host
	return dst, 0
}

func TestSubscriptionRoutes(t *testing.T) {
	exp := time.Now().Add(time.Hour)
	client := New(&memoryStore{data: fixtureStored(exp)})
	for _, tc := range []struct{ method, local, upstream, request, response string }{
		{"GET", "/v1/models?client_version=0.179.0", "/backend-api/codex/models?client_version=0.179.0", "", `{"models":[{"slug":"fixture"}]}`},
		{"POST", "/v1/responses/compact", "/backend-api/codex/responses/compact", `{ "input": [] }`, `{"output":[]}`},
		{"POST", "/v1/responses", "/backend-api/codex/responses", `{ "input": "λ http://localhost:9999/v1", "n": 12345678901234567890 }`, `{"ok": true}`},
	} {
		t.Run(tc.local, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Method != tc.method || r.RequestURI != tc.upstream || string(body) != tc.request {
					t.Errorf("unexpected request %s %s: %v", r.Method, r.RequestURI, err)
				}
				if r.Header.Get("Authorization") != "Bearer "+fixtureJWT(exp) || r.Header.Get("ChatGPT-Account-ID") != "example-account" {
					t.Error("wrong subscription credentials")
				}
				if r.Header.Get("Originator") != "codex_cli_rs" || r.Header.Get("User-Agent") != "fixture-client" {
					t.Error("client identity changed")
				}
				w.Header().Set("X-Request-Id", "fixture-request")
				fmt.Fprint(w, tc.response)
			}))
			defer server.Close()
			origin, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(tc.method, tc.local, strings.NewReader(tc.request))
			req.Header.Set("Authorization", "Bearer ignored")
			req.Header.Set("Originator", "codex_cli_rs")
			req.Header.Set("User-Agent", "fixture-client")
			w := httptest.NewRecorder()
			proxy.New(loopbackClient{client, origin}, "").ServeHTTP(w, req)
			if w.Code != 200 || w.Body.String() != tc.response || w.Header().Get("X-Request-Id") != "fixture-request" {
				t.Fatalf("unexpected response %d %q", w.Code, w.Body.String())
			}
		})
	}
}
