package chatgpt

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestMaintenanceRefreshesIdleExpiringCredentials(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour)), "refresh_token": "rotated"})
	}))
	defer server.Close()
	store := &memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))}
	client := New(store)
	client.tokenURL = server.URL
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
	deadline := time.After(2 * time.Second)
	for calls.Load() == 0 {
		select {
		case <-deadline:
			cancel()
			<-done
			t.Fatal("idle credentials were not refreshed")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	<-done
	if calls.Load() != 1 || store.saves != 1 {
		t.Fatalf("calls=%d saves=%d", calls.Load(), store.saves)
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func syntheticResponse(code int, body string, header http.Header) *http.Response {
	return &http.Response{StatusCode: code, Header: header, Body: io.NopCloser(strings.NewReader(body))}
}

func TestMaintenanceKeepsIdleCredentialsForThirtyDays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(time.Hour))}
		client := New(store)
		calls := 0
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls++
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour)), "refresh_token": "rotated"})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		time.Sleep(30 * 24 * time.Hour)
		cancel()
		<-done
		if calls < 700 || store.saves != calls {
			t.Fatalf("calls=%d saves=%d", calls, store.saves)
		}
		if _, _, err := client.Authorization(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMaintenanceRespectsRateLimitAndKeepsValidToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(4 * time.Minute))}
		client := New(store)
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			n := calls.Add(1)
			if n == 1 {
				return syntheticResponse(429, "{}", http.Header{"Retry-After": []string{"90"}}), nil
			}
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour))})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("initial calls=%d", calls.Load())
		}
		if _, _, err := client.Authorization(t.Context()); err != nil {
			t.Fatalf("valid token unavailable: %v", err)
		}
		time.Sleep(89 * time.Second)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("retried early: %d", calls.Load())
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatalf("retry calls=%d", calls.Load())
		}
		cancel()
		<-done
	})
}

type failOnceStore struct {
	memoryStore
	failed bool
}

func (s *failOnceStore) Save(data []byte) error {
	if !s.failed {
		s.failed = true
		return errors.New("synthetic save failure")
	}
	return s.memoryStore.Save(data)
}

func TestMaintenanceRetriesSavingRotationWithoutExchange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &failOnceStore{memoryStore: memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))}}
		client := New(store)
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour)), "refresh_token": "rotated"})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		cancel()
		<-done
		if calls.Load() != 1 || store.saves != 1 {
			t.Fatalf("calls=%d saves=%d", calls.Load(), store.saves)
		}
		if _, _, err := New(store).Authorization(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
