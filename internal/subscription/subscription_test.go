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

func TestAcquireAllRollsBackOnBusy(t *testing.T) {
	t.Setenv("MAG_HOME", t.TempDir())
	m, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Acquire("b", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := m.Start(context.Background(), &config.Config{Subscriptions: map[string]config.Subscription{"a": {Provider: "chatgpt"}, "b": {Provider: "chatgpt"}}}); !errors.Is(err, subscription.ErrBusy) {
		t.Fatalf("AcquireAll: %v", err)
	}
	a, err := m.Acquire("a", "chatgpt")
	if err != nil {
		t.Fatalf("lock was not rolled back: %v", err)
	}
	a.Close()
}

func TestCredentialCompatibilityAndBusyRead(t *testing.T) {
	root := t.TempDir()
	t.Setenv("MAG_HOME", root)
	t.Setenv("MAG_CREDENTIAL_STORE", "file")
	if err := os.MkdirAll(filepath.Join(root, "profiles"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "profiles", "main.json"), []byte("invalid legacy metadata"), 0600); err != nil {
		t.Fatal(err)
	}
	m, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	s, err := m.Acquire("main", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Save([]byte("synthetic credential")); err != nil {
		t.Fatal(err)
	}
	r, err := m.Read("main", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.Load()
	if err != nil || string(b) != "synthetic credential" {
		t.Fatalf("read: %q %v", b, err)
	}
	if err = r.Save([]byte("overwrite")); err == nil {
		t.Fatal("read-only save succeeded")
	}
	if err = m.Delete("main"); !errors.Is(err, subscription.ErrBusy) {
		t.Fatalf("delete while busy: %v", err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = m.Delete("main"); err != nil {
		t.Fatal(err)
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
