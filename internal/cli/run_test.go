package cli

import (
	"bytes"
	"context"
	"errors"
	"github.com/d1ys3nk0/mag/internal/provider"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
)

func TestRunRequiresConfiguredAPIKey(t *testing.T) {
	t.Setenv("SYNTHETIC_MAG_TEST_KEY", "")
	cfg := &config.Config{Server: config.Server{Auth: config.Auth{Enabled: true, APIKeyEnv: "SYNTHETIC_MAG_TEST_KEY"}}}
	err := runServer(t.Context(), nil, cfg, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "SYNTHETIC_MAG_TEST_KEY") {
		t.Fatalf("missing API key accepted: %v", err)
	}
}

func TestCredentialEventsAreSanitizedAndRetriesRateLimited(t *testing.T) {
	var out bytes.Buffer
	log := newCredentialReporter(&out, func(string) {})
	log.report("main", provider.CredentialEvent{Kind: provider.CredentialRetry, Delay: time.Second})
	log.report("main", provider.CredentialEvent{Kind: provider.CredentialRetry, Delay: time.Second})
	log.report("main", provider.CredentialEvent{Kind: "secret-token", Delay: time.Second})
	log.report("main", provider.CredentialEvent{Kind: provider.CredentialRevoked})
	if strings.Count(out.String(), "retry") != 1 || strings.Contains(out.String(), "secret-token") || !strings.Contains(out.String(), "revoked") {
		t.Fatal(out.String())
	}
}

func TestHandlerDrainWaitsForActiveRequests(t *testing.T) {
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	gate := &requestGate{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { close(entered); <-release })}
	go gate.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	<-entered
	go func() { _ = gate.drain(context.Background()); close(done) }()
	select {
	case <-done:
		t.Fatal("drain returned during request")
	default:
	}
	close(release)
	<-done
}

func TestHandlerDrainHonorsDeadline(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	gate := &requestGate{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { close(entered); <-release })}
	go gate.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	defer close(release)
	if err := gate.drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain: %v", err)
	}
}

type failedListener struct{}

func (failedListener) Accept() (net.Conn, error) { return nil, errors.New("synthetic accept failure") }
func (failedListener) Close() error              { return nil }
func (failedListener) Addr() net.Addr            { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }
func TestServeErrorCancelsServerWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	gate := &requestGate{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})}
	err := serveUntilStopped(ctx, &http.Server{Handler: gate}, failedListener{}, gate, func() { close(stopped) }, func() {})
	if err == nil || !strings.Contains(err.Error(), "synthetic accept failure") {
		t.Fatalf("serve: %v", err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("server work not canceled")
	}
}
