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

func TestMaintenanceDrainsExchangeAndSharesItWithRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))}
		client := New(store)
		started := make(chan struct{})
		reply := make(chan struct{})
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			close(started)
			<-reply
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour))})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		<-started
		requestDone := make(chan error, 1)
		go func() { _, _, err := client.Authorization(t.Context()); requestDone <- err }()
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("maintenance returned before exchange completed")
		default:
		}
		close(reply)
		<-done
		if err := <-requestDone; err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 || store.saves != 1 {
			t.Fatalf("calls=%d saves=%d", calls.Load(), store.saves)
		}
	})
}

func TestMaintenancePersistsRevocationAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))}
		client := New(store)
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return syntheticResponse(400, `{"error":"invalid_grant"}`, nil), nil
		})}
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(t.Context(), nil) }()
		<-done
		if calls.Load() != 1 || store.saves != 1 {
			t.Fatalf("calls=%d saves=%d", calls.Load(), store.saves)
		}
		if _, _, err := New(store).Authorization(t.Context()); !errors.Is(err, errReauthenticate) {
			t.Fatalf("restart: %v", err)
		}
	})
}

func TestMaintenanceRecoversAfterExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))}
		client := New(store)
		started := time.Now()
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			if time.Since(started) < 3*time.Minute {
				return syntheticResponse(503, "{}", nil), nil
			}
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour))})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		time.Sleep(90 * time.Second)
		if _, _, err := client.Authorization(t.Context()); err == nil {
			t.Fatal("served token with less than one minute remaining")
		}
		time.Sleep(12 * time.Minute)
		synctest.Wait()
		cancel()
		<-done
		if calls.Load() < 2 || store.saves != 1 {
			t.Fatalf("calls=%d saves=%d", calls.Load(), store.saves)
		}
		if _, _, err := client.Authorization(t.Context()); err != nil {
			t.Fatalf("recovery: %v", err)
		}
	})
}

func TestMaintenanceSchedulesSubscriptionsIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first, second atomic.Int32
		makeClient := func(expiry time.Duration, calls *atomic.Int32) *Client {
			c := New(&memoryStore{data: fixtureStored(time.Now().Add(expiry))})
			c.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
				calls.Add(1)
				body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour))})
				return syntheticResponse(200, string(body), nil), nil
			})}
			return c
		}
		a, b := makeClient(10*time.Minute, &first), makeClient(20*time.Minute, &second)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{}, 2)
		go func() { a.MaintainCredentials(ctx, nil); done <- struct{}{} }()
		go func() { b.MaintainCredentials(ctx, nil); done <- struct{}{} }()
		time.Sleep(6 * time.Minute)
		synctest.Wait()
		if first.Load() != 1 || second.Load() != 0 {
			t.Fatalf("first=%d second=%d", first.Load(), second.Load())
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		cancel()
		<-done
		<-done
		if second.Load() != 1 {
			t.Fatalf("second=%d", second.Load())
		}
	})
}

func TestMaintenanceRetriesNoFasterThanFiveSecondsNearExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(2 * time.Second))}
		client := New(store)
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return syntheticResponse(503, "{}", nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("initial calls=%d", calls.Load())
		}
		if _, _, err := client.Authorization(t.Context()); err == nil {
			t.Fatal("expected refresh failure")
		}
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("retried within five seconds: %d", calls.Load())
		}
		cancel()
		<-done
	})
}

func TestMaintenanceHonorsServiceUnavailableRetryAfterDate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))}
		client := New(store)
		var calls atomic.Int32
		retryAt := time.Now().Add(90 * time.Second).UTC().Format(http.TimeFormat)
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return syntheticResponse(503, "{}", http.Header{"Retry-After": []string{retryAt}}), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		synctest.Wait()
		time.Sleep(89 * time.Second)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("retried before HTTP date: %d", calls.Load())
		}
		cancel()
		<-done
	})
}

func TestMaintenanceInvalidationWakesScheduledRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := New(&memoryStore{data: fixtureStored(time.Now().Add(time.Hour))})
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(time.Hour))})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		synctest.Wait()
		_, generation, err := client.Authorization(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		client.Invalidate(generation)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("invalidation refreshes=%d", calls.Load())
		}
		cancel()
		<-done
	})
}

func TestMaintenanceShortNewTokenRefreshesAtHalfLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := New(&memoryStore{data: fixtureStored(time.Now().Add(2 * time.Minute))})
		var calls atomic.Int32
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			body, _ := json.Marshal(map[string]string{"access_token": fixtureJWT(time.Now().Add(4 * time.Minute))})
			return syntheticResponse(200, string(body), nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		synctest.Wait()
		time.Sleep(119 * time.Second)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("refreshed too early: %d", calls.Load())
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatalf("expected second refresh: %d", calls.Load())
		}
		cancel()
		<-done
	})
}

func TestMaintenanceSustainedOutageRespectsRetryFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := New(&memoryStore{data: fixtureStored(time.Now().Add(15 * time.Second))})
		var calls atomic.Int32
		var tooSoon atomic.Bool
		var previous time.Time
		client.http = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			now := time.Now()
			if !previous.IsZero() && now.Sub(previous) < 5*time.Second {
				tooSoon.Store(true)
			}
			previous = now
			calls.Add(1)
			return syntheticResponse(503, "{}", nil), nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); client.MaintainCredentials(ctx, nil) }()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		cancel()
		<-done
		if calls.Load() < 3 || tooSoon.Load() {
			t.Fatalf("calls=%d tooSoon=%v", calls.Load(), tooSoon.Load())
		}
	})
}
