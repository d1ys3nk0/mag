package chatgpt

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/state"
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

type databaseStore struct {
	db           *state.Store
	key          string
	beforeUpdate func(context.Context) error
}

func (s databaseStore) Load() ([]byte, error) {
	return s.LoadContext(context.Background())
}

func (s databaseStore) LoadContext(ctx context.Context) ([]byte, error) {
	raw, err := s.db.Get(ctx, "oauth", s.key)
	if err == nil && raw == nil {
		return nil, os.ErrNotExist
	}
	return raw, err
}

func (s databaseStore) Save(raw []byte) error {
	return s.UpdateContext(context.Background(), func([]byte) ([]byte, error) { return raw, nil })
}

func (s databaseStore) UpdateContext(ctx context.Context, update func([]byte) ([]byte, error)) error {
	if s.beforeUpdate != nil {
		if err := s.beforeUpdate(ctx); err != nil {
			return err
		}
	}
	return s.db.Update(ctx, "oauth", s.key, update)
}

func TestCompetingReplicasRefreshOnce(t *testing.T) {
	for _, backend := range []string{"SQLite", "PostgreSQL"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "PostgreSQL" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			root, key := t.TempDir(), "refresh-test-"+rand.Text()
			stores := make([]databaseStore, 2)
			for i := range stores {
				db, err := state.Open(root)
				if err != nil {
					t.Fatal(err)
				}
				stores[i] = databaseStore{db: db, key: key}
				t.Cleanup(func() { _ = db.Close() })
			}
			t.Cleanup(func() { _ = stores[0].Save(nil) })
			old := time.Now().Add(20 * time.Minute)
			if err := stores[0].Save(fixtureStored(old)); err != nil {
				t.Fatal(err)
			}
			next := fixtureJWT(time.Now().Add(time.Hour))
			var refreshes atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if refreshes.Add(1) != 1 {
					t.Error("second token exchange after a concurrent rotation")
					http.Error(w, `{"error":"invalid_grant"}`, 400)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]string{"access_token": next, "refresh_token": "synthetic-rotated"})
			}))
			defer upstream.Close()
			clients := make([]*Client, len(stores))
			var waiting atomic.Int32
			bothRead := make(chan struct{})
			for i, store := range stores {
				store.beforeUpdate = func(ctx context.Context) error {
					if waiting.Add(1) == int32(len(stores)) {
						close(bothRead)
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-bothRead:
						return nil
					}
				}
				client := New(store)
				client.tokenURL = upstream.URL
				_, generation, err := client.Authorization(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				client.Invalidate(generation)
				clients[i] = client
			}
			var workers sync.WaitGroup
			start := make(chan struct{})
			for _, client := range clients {
				workers.Go(func() {
					<-start
					headers, _, err := client.Authorization(t.Context())
					if err != nil || headers.Get("Authorization") != "Bearer "+next {
						t.Errorf("replica did not use the committed token: %v", err)
					}
				})
			}
			close(start)
			workers.Wait()
			if refreshes.Load() != 1 {
				t.Fatalf("got %d token exchanges, want one", refreshes.Load())
			}
			if err := stores[0].Save(nil); err != nil {
				t.Fatal(err)
			}
			for _, client := range clients {
				if _, _, err := client.Authorization(t.Context()); err == nil {
					t.Error("replica continued using cached authorization after logout")
				}
			}
		})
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

func TestRefreshSurvivesLeaderCancellation(t *testing.T) {
	next := fixtureJWT(time.Now().Add(time.Hour))
	started := make(chan struct{})
	reply := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-reply:
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": next, "refresh_token": "synthetic-rotated"})
		case <-r.Context().Done():
			t.Error("leader cancellation canceled the OAuth exchange")
		}
	}))
	defer upstream.Close()
	store := &memoryStore{data: fixtureStored(time.Now().Add(-time.Hour))}
	client := New(store)
	client.tokenURL = upstream.URL
	leader, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, _, err := client.Authorization(leader)
		finished <- err
	}()
	<-started
	cancel()
	waiter, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	_, _, waitErr := client.Authorization(waiter)
	close(reply)
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Errorf("waiter did not cancel: %v", waitErr)
	}
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Errorf("leader should return cancellation after saving: %v", err)
	}
	headers, _, err := New(store).Authorization(t.Context())
	if err != nil || headers.Get("Authorization") != "Bearer "+next || store.saves != 1 {
		t.Errorf("rotation did not persist across restart: %v", err)
	}
}

func TestNestedPermanentRefreshRejection(t *testing.T) {
	for _, code := range []string{"invalid_grant", "refresh_token_expired", "refresh_token_reused", "refresh_token_invalidated"} {
		t.Run(code, func(t *testing.T) {
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprintf(w, `{"error":{"code":%q,"message":"synthetic"}}`, code)
			}))
			defer upstream.Close()
			store := &memoryStore{data: fixtureStored(time.Now().Add(-time.Hour))}
			for range 2 {
				client := New(store)
				client.tokenURL = upstream.URL
				if _, _, err := client.Authorization(t.Context()); !errors.Is(err, errReauthenticate) {
					t.Errorf("expected permanent rejection: %v", err)
				}
			}
			if calls.Load() != 1 || store.saves != 1 {
				t.Error("revocation must persist across restart")
			}
		})
	}
}

func TestRefreshCommitFailureFencesConsumedGrant(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stable := databaseStore{db: db, key: "commit-failure"}
	if err := stable.Save(fixtureStored(time.Now().Add(-time.Hour))); err != nil {
		t.Fatal(err)
	}
	var exchanged atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		exchanged.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour)), "refresh_token": "rotated"})
	}))
	defer upstream.Close()
	failing := stable
	failing.beforeUpdate = func(context.Context) error {
		if exchanged.Load() > 0 {
			return errors.New("publication unavailable")
		}
		return nil
	}
	leader := New(failing)
	leader.tokenURL = upstream.URL
	if _, _, err := leader.Authorization(t.Context()); err == nil {
		t.Fatal("uncommitted rotation exposed")
	}
	if err := stable.UpdateContext(t.Context(), func(raw []byte) ([]byte, error) {
		current, err := decodeStored(raw)
		if err != nil {
			return nil, err
		}
		if current.RefreshUntil == 0 {
			return nil, errors.New("missing durable marker")
		}
		current.RefreshUntil = time.Now().Add(-time.Millisecond).UnixMilli()
		return json.Marshal(current)
	}); err != nil {
		t.Fatal(err)
	}
	peer := New(stable)
	peer.tokenURL = upstream.URL
	if _, _, err := peer.Authorization(t.Context()); !errors.Is(err, errReauthenticate) {
		t.Fatalf("peer auth: %v", err)
	}
	if exchanged.Load() != 1 {
		t.Fatalf("token exchanges: %d", exchanged.Load())
	}
}

func TestRefreshRateLimitBackoffIsShared(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := databaseStore{db: db, key: "shared-rate-limit"}
	if err := store.Save(fixtureStored(time.Now().Add(-time.Hour))); err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.Header().Set("Retry-After", "30")
		http.Error(w, "try later", http.StatusTooManyRequests)
	}))
	defer upstream.Close()
	for range 2 {
		client := New(store)
		client.tokenURL = upstream.URL
		if _, _, err := client.Authorization(t.Context()); err == nil {
			t.Fatal("rate-limited expired authorization was accepted")
		}
	}
	raw, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	record, err := decodeStored(raw)
	if err != nil {
		t.Fatal(err)
	}
	record.AccessToken = fixtureJWT(time.Now().Add(4 * time.Minute))
	raw, err = json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(raw); err != nil {
		t.Fatal(err)
	}
	if _, _, err := New(store).Authorization(t.Context()); err != nil {
		t.Fatalf("retry deadline hid a healthy bearer: %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("token exchanges: %d", attempts.Load())
	}
}

func TestUsableBearerDuringPeerRefreshAndCallerCancellation(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := databaseStore{db: db, key: "usable-during-refresh"}
	old := fixtureStored(time.Now().Add(4 * time.Minute))
	if err := store.Save(old); err != nil {
		t.Fatal(err)
	}
	initial, err := decodeStored(old)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	next := fixtureJWT(time.Now().Add(time.Hour))
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": next, "refresh_token": "rotated"})
	}))
	defer upstream.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	leader, peer := New(store), New(store)
	leader.tokenURL = upstream.URL
	_, generation, err := leader.Authorization(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	leader.Invalidate(generation)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() { _, _, err := leader.Authorization(ctx); finished <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("issuer did not see exchange")
	}
	cancel()
	peerCtx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	headers, _, err := peer.Authorization(peerCtx)
	if err != nil || headers.Get("Authorization") != "Bearer "+initial.AccessToken {
		t.Fatalf("valid bearer was blocked by the peer marker: %v", err)
	}
	close(release)
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader caller result: %v", err)
	}
	headers, _, err = peer.Authorization(t.Context())
	if err != nil || headers.Get("Authorization") != "Bearer "+next {
		t.Fatalf("rotation was discarded after caller cancellation: %v", err)
	}
}
