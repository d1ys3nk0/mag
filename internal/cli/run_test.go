package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/stp/internal/provider"
)

type syntheticClient struct {
	provider.Client
	endpoint  *url.URL
	statusErr error
}

func (c syntheticClient) Status(context.Context) (provider.Status, error) {
	return provider.Status{}, c.statusErr
}
func (c syntheticClient) Target(_ string, path string) (*url.URL, int) {
	target := *c.endpoint
	target.Path = "/backend" + strings.TrimPrefix(path, "/v1")
	return &target, 0
}
func (syntheticClient) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer subscription"}}, 1, nil
}

func TestRunValidatesSubscriptionBeforeListening(t *testing.T) {
	rejected := errors.New("invalid session")
	err := serve(t.Context(), syntheticClient{statusErr: rejected}, serverOptions{host: "deliberately invalid address"}, io.Discard)
	if !errors.Is(err, rejected) {
		t.Fatalf("expected subscription rejection, got %v", err)
	}
}

func TestListenerAuthentication(t *testing.T) {
	t.Setenv("STP_API_KEY", "synthetic-local-key")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer subscription" {
			t.Error("wrong upstream identity")
		}
		fmt.Fprint(w, r.URL.RequestURI())
	}))
	defer upstream.Close()
	endpoint, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []bool{false, true} {
		t.Run(fmt.Sprintf("required=%v", required), func(t *testing.T) {
			opts := serverOptions{host: "127.0.0.1", port: 8080, requireKey: required}
			if err := opts.validate(); err != nil {
				t.Fatal(err)
			}
			opts.port = 0
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			output := make(messages, 1)
			done := make(chan error, 1)
			go func() { done <- serve(ctx, syntheticClient{endpoint: endpoint}, opts, output) }()
			var base string
			select {
			case line := <-output:
				base = strings.TrimSpace(strings.TrimPrefix(line, "Listening at "))
			case err := <-done:
				t.Fatalf("server exited: %v", err)
			case <-ctx.Done():
				t.Fatal("listener did not start")
			}
			for _, key := range []string{"", "wrong", "synthetic-local-key"} {
				req, err := http.NewRequestWithContext(ctx, "POST", base+"/responses?x=1", nil)
				if err != nil {
					t.Fatal(err)
				}
				if key != "" {
					req.Header.Set("Authorization", "Bearer "+key)
				}
				res, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				if required && key != "synthetic-local-key" {
					if res.StatusCode != 401 {
						t.Fatalf("unexpected status %d", res.StatusCode)
					}
				} else if res.StatusCode != 200 || string(body) != "/backend/responses?x=1" {
					t.Fatalf("unexpected response %d %q", res.StatusCode, body)
				}
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

type messages chan string

func (m messages) Write(p []byte) (int, error) { m <- string(p); return len(p), nil }
