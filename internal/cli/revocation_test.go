package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func TestManagedRevocationCutsOffActiveStream(t *testing.T) {
	keys := clientkey.Open(t.TempDir())
	service, secret, err := keys.Create("Service", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := keys.Create("Other", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	gate := newKeyGate(keys, func(w http.ResponseWriter, r *http.Request) (*http.Request, string) {
		id, _ := keys.Authorize(r.Header.Get("Authorization"), "default")
		if id == "" {
			w.WriteHeader(401)
			return nil, ""
		}
		return r, id
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/stream" {
			w.WriteHeader(204)
			return
		}
		defer close(exited)
		fmt.Fprintln(w, "started")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	server := httptest.NewUnstartedServer(gate)
	server.Config.ConnContext = keyConnContext
	server.Start()
	defer server.Close()
	control, err := keys.StartControl(gate.revoke)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	request := func(path, token string) *http.Response {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		t.Cleanup(cancel)
		req, err := http.NewRequestWithContext(ctx, "GET", server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", token)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}
	stream := request("/stream", secret)
	if err := keys.RevokeManaged(service.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
	default:
		t.Fatal("received success while revoked stream was still running")
	}
	if _, err := io.ReadAll(stream.Body); err == nil {
		t.Fatal("revoked client stream was not disconnected")
	}
	if request("/models", secret).StatusCode != 401 || request("/models", other).StatusCode != 204 {
		t.Fatal("revocation did not isolate the affected key")
	}
	if err := keys.RevokeManaged(service.ID); err != nil {
		t.Fatalf("retry after completed revocation: %v", err)
	}
}
