package subscription_test

import (
	"context"
	"errors"
	"github.com/d1ys3nk0/stp/internal/config"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/stp/internal/subscription"
)

func TestAcquireAllRollsBackOnBusy(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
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
	t.Setenv("STP_HOME", root)
	t.Setenv("STP_CREDENTIAL_STORE", "file")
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
