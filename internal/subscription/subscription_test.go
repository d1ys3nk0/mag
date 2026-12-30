package subscription_test

import (
	"context"
	"errors"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/provider"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/mag/internal/subscription"
)

func TestCredentialsAcrossManagers(t *testing.T) {
	root := t.TempDir()
	t.Setenv("MAG_HOME", root)
	first, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	writer, err := first.Acquire("main", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	reader, err := second.Read("main", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Save([]byte("synthetic credential")); err != nil {
		t.Fatal(err)
	}
	raw, err := reader.Load()
	if err != nil || string(raw) != "synthetic credential" {
		t.Fatalf("read: %q, %v", raw, err)
	}
	if err := reader.Save([]byte("overwrite")); err == nil {
		t.Fatal("read-only save succeeded")
	}
	if err := second.Delete("main"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Load(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replica still sees deleted credential: %v", err)
	}
}

type maintainer struct {
	started chan struct{}
	stopped chan struct{}
	release chan struct{}
}

func (*maintainer) Login(context.Context, string, string) error     { return nil }
func (*maintainer) Status(context.Context) (provider.Status, error) { return provider.Status{}, nil }
func (*maintainer) ReadStatus(context.Context) (provider.Status, error) {
	return provider.Status{}, nil
}
func (*maintainer) Target(string, string) (*url.URL, int)                      { return nil, 0 }
func (*maintainer) Authorization(context.Context) (http.Header, uint64, error) { return nil, 0, nil }
func (*maintainer) Invalidate(uint64)                                          {}
func (m *maintainer) MaintainCredentials(ctx context.Context, report func(provider.CredentialEvent)) {
	close(m.started)
	<-ctx.Done()
	close(m.stopped)
	<-m.release
}
func TestRegistryStopsAndJoinsMaintenanceBeforeClose(t *testing.T) {
	m := &maintainer{started: make(chan struct{}), stopped: make(chan struct{}), release: make(chan struct{})}
	reg := &subscription.Registry{Subscriptions: map[string]*subscription.Subscription{"one": {Client: m}}}
	reg.StartMaintenance(context.Background(), func(string, provider.CredentialEvent) {})
	<-m.started
	done := make(chan struct{})
	go func() { _ = reg.Close(); close(done) }()
	<-m.stopped
	select {
	case <-done:
		t.Fatal("Close returned before maintenance exited")
	default:
	}
	close(m.release)
	<-done
}

func TestStartResolvesLocalOnlyUpstreamSecrets(t *testing.T) {
	t.Setenv("MAG_HOME", t.TempDir())
	t.Setenv("MAG_TEST_UPSTREAM_TOKEN", "synthetic-env")
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("synthetic-file\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Upstreams: map[string]config.Upstream{
		"env":   {APIKeyEnv: "MAG_TEST_UPSTREAM_TOKEN"},
		"file":  {APIKeyFile: path},
		"local": {Unauthenticated: true},
	}}
	m, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	reg, err := m.Start(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	for name, want := range map[string]string{"env": "synthetic-env", "file": "synthetic-file", "local": ""} {
		if got, ok := reg.UpstreamTokens[name]; !ok || got != want {
			t.Errorf("upstream %s did not resolve its own credential", name)
		}
	}
	t.Setenv("MAG_TEST_UPSTREAM_TOKEN", "")
	if _, err := m.Start(t.Context(), cfg); err == nil {
		t.Fatal("startup accepted an empty configured token")
	}
}

func TestMixedGroupCanStartWithoutChatGPTCredentials(t *testing.T) {
	t.Setenv("MAG_HOME", t.TempDir())
	t.Setenv("MAG_CREDENTIAL_STORE", "file")
	m, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Subscriptions: map[string]config.Subscription{"chatgpt": {Provider: "chatgpt"}},
		Upstreams:     map[string]config.Upstream{"local": {Unauthenticated: true}},
		Groups:        map[string]config.Group{"mixed": {Subscriptions: []string{"chatgpt"}, Upstreams: []string{"local"}}},
	}
	reg, err := m.Start(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Groups["mixed"] = config.Group{Subscriptions: []string{"chatgpt"}}
	if _, err := m.Start(t.Context(), cfg); err == nil {
		t.Fatal("legacy ChatGPT group started without credentials")
	}
}
