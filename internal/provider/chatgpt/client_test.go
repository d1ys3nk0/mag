package chatgpt

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memoryStore struct {
	data  []byte
	saves int
}

func (s *memoryStore) Load() ([]byte, error) {
	if s.data == nil {
		return nil, os.ErrNotExist
	}
	return s.data, nil
}

func (s *memoryStore) Save(data []byte) error {
	s.data = append([]byte(nil), data...)
	s.saves++
	return nil
}

func fixtureJWT(exp time.Time) string {
	payload := fmt.Sprintf(`{"exp":%d,"email":"test@example.test","https://api.openai.com/auth":{"chatgpt_account_id":"example-account"}}`, exp.Unix())
	return "e30." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".synthetic"
}

func fixtureAuth(exp time.Time) []byte {
	return []byte(fmt.Sprintf(`{"auth_mode":"chatgpt","tokens":{"access_token":%q,"refresh_token":"synthetic-refresh","account_id":"example-account"}}`, fixtureJWT(exp)))
}

func fixtureStored(exp time.Time) []byte {
	return []byte(fmt.Sprintf(`{"access_token":%q,"refresh_token":"synthetic-refresh","account_id":"example-account"}`, fixtureJWT(exp)))
}

func TestImportAndRoute(t *testing.T) {
	store := new(memoryStore)
	client := New(store)
	path := filepath.Join(t.TempDir(), "auth.json")
	raw := fixtureAuth(time.Now().Add(time.Hour))
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := client.Login(t.Context(), "file", path); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(raw) {
		t.Fatalf("source file was modified: %v", err)
	}
	fromDisk := New(store)
	headers, _, err := fromDisk.Authorization(t.Context())
	if err != nil || headers.Get("ChatGPT-Account-ID") != "example-account" {
		t.Fatalf("authorization from imported file failed: %v", err)
	}
	target, status := client.Target("POST", "/v1/responses/compact")
	if status != 0 || target == nil || target.String() != "https://chatgpt.com/backend-api/codex/responses/compact" {
		t.Errorf("compact route: %v, %d", target, status)
	}
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{"GET", "/v1/responses", 0}, {"GET", "/v1/models", 0},
		{"POST", "/v1/models", 405}, {"GET", "/unmapped", 404},
	} {
		if _, status := client.Target(tc.method, tc.path); status != tc.code {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, status, tc.code)
		}
	}
}

func TestConcurrentRefreshAndRestart(t *testing.T) {
	next := fixtureJWT(time.Now().Add(time.Hour))
	var refreshes atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refreshes.Add(1)
		var payload map[string]string
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload["refresh_token"] != "synthetic-refresh" || payload["grant_type"] != "refresh_token" {
			t.Error("unexpected OAuth refresh request")
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": next, "refresh_token": "synthetic-rotated"})
	}))
	defer upstream.Close()
	store := &memoryStore{data: fixtureStored(time.Now().Add(-time.Hour))}
	client := New(store)
	client.tokenURL = upstream.URL
	var group sync.WaitGroup
	for range 100 {
		group.Go(func() {
			headers, generation, err := client.Authorization(context.Background())
			if err != nil || generation == 0 || headers.Get("Authorization") != "Bearer "+next {
				t.Errorf("expected persisted refreshed authorization: %v", err)
			}
		})
	}
	group.Wait()
	if refreshes.Load() != 1 || store.saves != 1 {
		t.Fatalf("refreshes=%d saves=%d", refreshes.Load(), store.saves)
	}
	headers, _, err := New(store).Authorization(t.Context())
	if err != nil || headers.Get("Authorization") != "Bearer "+next {
		t.Errorf("restart failed: %v", err)
	}
}

func TestStatusAndRevocation(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			http.Error(w, `{"error":"invalid_grant"}`, 400)
			return
		}
		if r.Header.Get("Authorization") == "" || r.Header.Get("ChatGPT-Account-ID") != "example-account" {
			t.Error("missing profile authorization")
		}
		fmt.Fprint(w, `{"account_id":"example-account","plan_type":"plus","rate_limit":{"allowed":false,"primary_window":{"used_percent":100,"limit_window_seconds":18000,"reset_at":2000000000}},"additional_rate_limits":[{"limit_name":"extra","rate_limit":{"secondary_window":{"used_percent":40,"reset_at":2000001000}}}],"credits":{"balance":"9.99"}}`)
	}))
	defer upstream.Close()
	client := New(&memoryStore{data: fixtureStored(time.Now().Add(time.Hour))})
	client.usageURL, client.tokenURL = upstream.URL, upstream.URL
	status, err := client.Status(t.Context())
	if err != nil || status.Plan != "plus" || len(status.Windows) != 2 || status.Credits != "9.99" {
		t.Fatalf("usage status: %+v, %v", status, err)
	}
	_, generation, err := client.Authorization(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	client.Invalidate(generation)
	if _, _, err := client.Authorization(t.Context()); err == nil {
		t.Fatal("revoked credential was accepted")
	}
}

func TestReadStatusDoesNotRefresh(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("read-only status attempted a token refresh")
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer upstream.Close()
	store := &memoryStore{data: fixtureStored(time.Now().Add(-time.Hour))}
	client := New(store)
	client.tokenURL, client.usageURL = upstream.URL, upstream.URL
	if _, err := client.ReadStatus(t.Context()); err == nil {
		t.Fatal("read-only status accepted an upstream rejection")
	}
	if store.saves != 0 {
		t.Fatal("read-only status wrote credentials")
	}
}

func TestImportRejectsAPIKeyAndUnknownIssuer(t *testing.T) {
	for name, raw := range map[string][]byte{
		"API key":         []byte(`{"auth_mode":"apikey","OPENAI_API_KEY":"synthetic"}`),
		"external issuer": []byte(fmt.Sprintf(`{"auth_mode":"chatgpt","tokens":{"access_token":%q,"refresh_token":"synthetic","account_id":"example-account","oauth_provenance":{"issuer":"https://example.test","client_id":"synthetic"}}}`, fixtureJWT(time.Now().Add(time.Hour)))),
	} {
		t.Run(name, func(t *testing.T) {
			store := new(memoryStore)
			client := New(store)
			path := filepath.Join(t.TempDir(), "auth.json")
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			if err := client.Login(t.Context(), "file", path); err == nil || store.saves != 0 {
				t.Fatal("unsupported credentials were imported")
			}
		})
	}
}
