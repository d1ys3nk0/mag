package credential_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/mag/internal/credential"
)

func TestFileCredentialsPersistAndDelete(t *testing.T) {
	t.Setenv("MAG_CREDENTIAL_STORE", "file")
	root := t.TempDir()
	s := credential.New(root, "main")
	data := bytes.Repeat([]byte("synthetic-codex-token-"), 600)
	if err := s.Save(data); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(root, "credentials", "main.json"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("credential permissions: %o", info.Mode().Perm())
	}
	got, err := credential.New(root, "main").Load()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("credentials differ")
	}
	if err := s.Delete(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted secret: %v", err)
	}
}

func TestUnavailableDesktopSecretServiceDoesNotFallBack(t *testing.T) {
	t.Setenv("MAG_CREDENTIAL_STORE", "")
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/nonexistent/mag-test-bus")
	t.Setenv("DISPLAY", ":0")
	root := t.TempDir()
	if err := credential.New(root, "main").Save([]byte("secret")); err == nil {
		t.Fatal("unavailable Secret Service accepted")
	}
	if _, err := os.Stat(filepath.Join(root, "credentials", "main.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("plaintext fallback: %v", err)
	}
}
