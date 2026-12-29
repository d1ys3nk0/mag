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

	service, serviceSecret, err := writer.Create("Service client", []string{"employees"})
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

func TestBootstrapUnderTraversalOnlyAncestor(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory read permissions")
	}
	parent := t.TempDir()
	root := filepath.Join(parent, "state")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0700) })
	registry := clientkey.Open(root)
	if err := os.Chmod(parent, 0300); err != nil {
		t.Fatal(err)
	}
	if _, _, err := registry.Create("Service", []string{"employees"}); err == nil {
		t.Fatal("creation acknowledged a writable directory edge that could not be synced")
	}
	if err := os.Chmod(parent, 0100); err != nil {
		t.Fatal(err)
	}
	key, secret, err := registry.Create("Service", []string{"employees"})
	if err != nil {
		t.Fatalf("bootstrap in established state below a non-writable ancestor: %v", err)
	}
	if id, err := registry.Authorize(secret, "employees"); id != key.ID || err != nil {
		t.Fatal("issued key was not persisted")
	}
}

func TestReplacementPreservesAuthenticatedOwner(t *testing.T) {
	root := t.TempDir()
	keys := clientkey.Open(root)
	original, secret, err := keys.Create("Same name", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := keys.Create("Same name", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	replacement, replacementSecret, err := keys.Replace(original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if original.OwnerID == "" || original.OwnerID == other.OwnerID || replacement.OwnerID != original.OwnerID || replacement.ID == original.ID {
		t.Fatal("replacement and duplicate display name did not retain separate ownership")
	}
	if err := keys.Revoke(original.ID); err != nil {
		t.Fatal(err)
	}
	reopened := clientkey.Open(root)
	denied, err := reopened.Authenticate(secret, "default")
	if err != nil || denied.ID != "" {
		t.Fatalf("revoked credential survived restart: %v", err)
	}
	admitted, err := reopened.Authenticate(replacementSecret, "default")
	if err != nil || admitted.ID != replacement.ID || admitted.OwnerID != original.OwnerID {
		t.Fatalf("replacement owner was not retained: %v", err)
	}
}
