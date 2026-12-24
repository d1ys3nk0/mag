package credential_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/mag/internal/credential"
	"github.com/zalando/go-keyring"
)

func TestKeyringProtectsLargeCredentials(t *testing.T) {
	keyring.MockInit()
	defer keyring.MockRestore()
	t.Setenv("MAG_CREDENTIAL_STORE", "keyring")
	root := t.TempDir()
	s := credential.New(root, "main")
	data := bytes.Repeat([]byte("synthetic-codex-token-"), 600)
	if err := s.Save(data); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(root))
	storedKey, err := keyring.Get("mag", hex.EncodeToString(sum[:])+":main")
	if err != nil || len(storedKey) != 44 {
		t.Fatalf("unexpected keyring entry length %d: %v", len(storedKey), err)
	}
	disk, err := os.ReadFile(filepath.Join(root, "credentials", "main.json"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(disk, []byte("synthetic-codex-token")) {
		t.Fatal("credential stored in plaintext")
	}
	got, err := s.Load()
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

func TestDeniedDesktopKeyringDoesNotFallBack(t *testing.T) {
	keyring.MockInitWithError(errors.New("locked"))
	defer keyring.MockRestore()
	t.Setenv("MAG_CREDENTIAL_STORE", "")
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/desktop")
	t.Setenv("DISPLAY", ":0")
	root := t.TempDir()
	s := credential.New(root, "main")
	if err := s.Save([]byte("secret")); err == nil {
		t.Fatal("locked keyring accepted")
	}
	if _, err := os.Stat(filepath.Join(root, "credentials", "main.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("plaintext fallback: %v", err)
	}
}

func TestFailureToWriteSecretRemovesNewKeyringEntry(t *testing.T) {
	keyring.MockInit()
	defer keyring.MockRestore()
	t.Setenv("MAG_CREDENTIAL_STORE", "keyring")
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "credentials", "main.json"), 0700); err != nil {
		t.Fatal(err)
	}
	s := credential.New(root, "main")
	if err := s.Save([]byte("secret")); err == nil {
		t.Fatal("save unexpectedly succeeded")
	}
	sum := sha256.Sum256([]byte(root))
	if _, err := keyring.Get("mag", hex.EncodeToString(sum[:])+":main"); !errors.Is(err, keyring.ErrNotFound) {
		t.Fatalf("key remains: %v", err)
	}
}
