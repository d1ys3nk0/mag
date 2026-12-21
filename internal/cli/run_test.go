package cli

import (
	"bytes"
	"github.com/d1ys3nk0/stp/internal/provider"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/stp/internal/config"
)

func TestRunRequiresConfiguredAPIKey(t *testing.T) {
	t.Setenv("SYNTHETIC_STP_TEST_KEY", "")
	cfg := &config.Config{Server: config.Server{Auth: config.Auth{Enabled: true, APIKeyEnv: "SYNTHETIC_STP_TEST_KEY"}}}
	err := runServer(t.Context(), nil, cfg, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "SYNTHETIC_STP_TEST_KEY") {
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
	go func() { gate.drain(); close(done) }()
	select {
	case <-done:
		t.Fatal("drain returned during request")
	default:
	}
	close(release)
	<-done
}
