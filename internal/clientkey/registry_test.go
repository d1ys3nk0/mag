package clientkey_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func TestAuthorizationReadsPublishedState(t *testing.T) {
	root := filepath.Join(t.TempDir(), "first", "nested", "state")
	reader := clientkey.Open(root)
	writer := clientkey.Open(root)
	expect := func(registry clientkey.Registry, secret, group, id string, wantErr bool) {
		t.Helper()
		got, err := registry.Authorize(secret, group)
		if got != id || (err != nil) != wantErr {
			t.Fatalf("authorization for %s got ID %q and error %v", group, got, err)
		}
	}
	expect(reader, "mag_unused.unknown", "employees", "", false)

	service, serviceSecret, err := writer.Create("LiteLLM", []string{"employees"})
	if err != nil {
		t.Fatal(err)
	}
	personal, personalSecret, err := writer.Create("Operator", []string{"employees", "personal"})
	if err != nil {
		t.Fatal(err)
	}
	expect(reader, serviceSecret, "employees", service.ID, false)
	expect(reader, serviceSecret, "personal", "", false)
	expect(reader, personalSecret, "personal", personal.ID, false)
	expect(reader, personalSecret+"x", "personal", "", false)
	if err := writer.Revoke(service.ID); err != nil {
		t.Fatal(err)
	}
	expect(reader, serviceSecret, "employees", "", false)
	expect(reader, personalSecret, "employees", personal.ID, false)
	expect(clientkey.Open(root), personalSecret, "personal", personal.ID, false)

	path := filepath.Join(root, "client-keys.json")
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, []byte(personalSecret)) {
		t.Fatalf("failed to read registry or found a plaintext secret: %v", err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	expect(reader, personalSecret, "personal", "", true)
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw, []byte("damaged text")...), 0600); err != nil {
		t.Fatal(err)
	}
	expect(reader, personalSecret, "personal", "", true)
	if _, _, err := writer.Create("New", []string{"employees"}); err == nil {
		t.Fatal("creation overwrote unreadable state")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	expect(reader, personalSecret, "personal", "", false)
}
