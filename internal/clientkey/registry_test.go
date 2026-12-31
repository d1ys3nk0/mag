package clientkey_test

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/state"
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

	db, err := state.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	raw, err := db.Get(ctx, "client-keys", "grants")
	if err != nil || len(raw) == 0 || bytes.Contains(raw, []byte(personalSecret)) {
		t.Fatalf("failed to read registry or found a plaintext secret: %v", err)
	}
	if err := db.Update(ctx, "client-keys", "grants", func(data []byte) ([]byte, error) {
		return append(data, []byte("damaged text")...), nil
	}); err != nil {
		t.Fatal(err)
	}
	expect(reader, personalSecret, "personal", "", true)
	if _, _, err := writer.Create("New", []string{"employees"}); err == nil {
		t.Fatal("creation overwrote unreadable state")
	}
}

func TestGrantsAcrossPostgresReplicas(t *testing.T) {
	dsn := os.Getenv("MAG_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
	}
	t.Setenv("MAG_DATABASE_URL", dsn)
	replicas := make([]clientkey.Registry, 2)
	for i := range replicas {
		root := filepath.Join(t.TempDir(), "no-local-storage")
		db, err := state.Open(root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		replicas[i] = clientkey.FromStore(root, db)
		if _, err := os.Stat(root); !os.IsNotExist(err) {
			t.Fatalf("unexpected local state directory: %v", err)
		}
	}
	first, second := replicas[0], replicas[1]
	var workers sync.WaitGroup
	const count = 16
	keys := make([]clientkey.Key, count)
	tokens := make([]string, count)
	for i := range count {
		workers.Go(func() {
			var err error
			keys[i], tokens[i], err = replicas[i%2].Create("Concurrent grant", []string{"shared-test"})
			if err != nil {
				t.Error(err)
			}
		})
	}
	workers.Wait()
	for i, key := range keys {
		if id, err := second.Authorize(tokens[i], "shared-test"); err != nil || id == "" || id != key.ID {
			t.Fatalf("committed grant missing from second replica: %q, %v", id, err)
		}
		if err := first.RevokeManaged(key.ID); err != nil {
			t.Fatal(err)
		}
		if id, err := second.Authorize(tokens[i], "shared-test"); err != nil || id != "" {
			t.Fatalf("second replica admitted revoked grant: %q, %v", id, err)
		}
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
	replacement, replacementSecret, err := keys.Replace(original.ID, "")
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
