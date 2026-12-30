package clientkey_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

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

func TestLiteLLMImportRetainsOwnerAndRevocation(t *testing.T) {
	registry := clientkey.Open(t.TempDir())
	token := "synthetic-client"
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(token)))
	grant := clientkey.Grant{Groups: []string{"default"}, Models: []string{}, Services: []string{"inference"}}
	input := clientkey.LiteLLMExport{Instance: "source-a", Keys: []clientkey.LiteLLMKey{
		{SHA256: hash, VerifiedUserID: "u1"},
	}}
	importKeys := func() {
		t.Helper()
		if _, err := registry.ImportLiteLLM(input, grant); err != nil {
			t.Fatal(err)
		}
	}
	importKeys()
	key, err := registry.Authenticate(token, "default")
	if err != nil || key.ID == "" || key.OwnerID == "" || key.Models == nil || !slices.Equal(key.Services, grant.Services) {
		t.Fatalf("import did not publish the expected grant: %v", err)
	}
	sibling, siblingToken, err := registry.IssueOwned(key.OwnerID, "Another device", grant)
	if err != nil || sibling.OwnerID != key.OwnerID || sibling.ID == key.ID {
		t.Fatalf("additional key did not retain the owner: %v", err)
	}
	if err := registry.RevokeManaged(key.ID); err != nil {
		t.Fatal(err)
	}
	importKeys()
	if got, err := registry.Authorize(token, "default"); err != nil || got != "" {
		t.Fatalf("reimport resurrected the revoked key: %v", err)
	}
	if got, err := registry.Authorize(siblingToken, "default"); err != nil || got != sibling.ID {
		t.Fatalf("revocation affected a sibling key: %v", err)
	}
}

func TestLiteLLMImportUsesVerifiedInstanceIdentity(t *testing.T) {
	registry := clientkey.Open(t.TempDir())
	existing, _, err := registry.Create("Existing", []string{"default"})
	if err != nil {
		t.Fatal(err)
	}
	grant := clientkey.Grant{Groups: []string{"default"}}
	key := func(token, user string) clientkey.LiteLLMKey {
		return clientkey.LiteLLMKey{
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(token))), VerifiedUserID: user,
		}
	}
	importKeys := func(input clientkey.LiteLLMExport) {
		t.Helper()
		if _, err := registry.ImportLiteLLM(input, grant); err != nil {
			t.Fatal(err)
		}
	}
	importKeys(clientkey.LiteLLMExport{
		Instance: "a", OwnerMappings: map[string]string{"verified": existing.OwnerID},
		Keys: []clientkey.LiteLLMKey{key("mapped", "verified"), key("unknown-a", ""), key("unknown-b", "")},
	})
	importKeys(clientkey.LiteLLMExport{Instance: "a", Keys: []clientkey.LiteLLMKey{key("same", "verified")}})
	importKeys(clientkey.LiteLLMExport{Instance: "b", Keys: []clientkey.LiteLLMKey{key("other-instance", "verified")}})
	owner := func(token string) string {
		t.Helper()
		got, err := registry.Authenticate(token, "default")
		if err != nil || got.OwnerID == "" {
			t.Fatalf("imported key has no usable owner: %v", err)
		}
		return got.OwnerID
	}
	if owner("mapped") != existing.OwnerID || owner("same") != existing.OwnerID || owner("other-instance") == existing.OwnerID ||
		owner("unknown-a") == owner("unknown-b") {
		t.Fatal("import used the wrong owner")
	}
	if _, err := registry.ImportLiteLLM(clientkey.LiteLLMExport{
		Instance: "a", OwnerMappings: map[string]string{"verified": owner("other-instance")},
		Keys: []clientkey.LiteLLMKey{key("mapped", "verified")},
	}, grant); err == nil {
		t.Fatal("import moved an established verified owner")
	}
	if _, err := registry.ImportLiteLLM(clientkey.LiteLLMExport{
		Instance: "b", OwnerMappings: map[string]string{"verified": "unknown-owner"},
		Keys: []clientkey.LiteLLMKey{key("unpublished", "verified")},
	}, grant); err == nil {
		t.Fatal("import accepted a nonexistent mapped owner")
	}
}

func TestLiteLLMReimportCannotRestoreInactiveCredentials(t *testing.T) {
	registry := clientkey.Open(t.TempDir())
	past := time.Now().Add(-time.Hour)
	grant := clientkey.Grant{Groups: []string{"default"}, Models: []string{"model-a"}}
	input := clientkey.LiteLLMExport{Instance: "source"}
	status := []clientkey.LiteLLMKey{{Blocked: true}, {ExpiresAt: &past}, {Revoked: true}, {}}
	for i := range status {
		status[i].SHA256 = fmt.Sprintf("%x", sha256.Sum256(fmt.Append(nil, i)))
	}
	input.Keys = slices.Clone(status)
	input.Keys[0].Blocked = false
	if inserted, err := registry.ImportLiteLLM(input, grant); err != nil || inserted != len(status) {
		t.Fatalf("initial import failed: %v", err)
	}
	input.Keys = status
	if inserted, err := registry.ImportLiteLLM(input, grant); err != nil || inserted != 0 {
		t.Fatalf("status update failed: %v", err)
	}
	for i := range input.Keys {
		input.Keys[i] = clientkey.LiteLLMKey{SHA256: status[i].SHA256}
	}
	if inserted, err := registry.ImportLiteLLM(input, clientkey.Grant{Groups: []string{"other"}}); err != nil || inserted != 0 {
		t.Fatalf("reimport failed: %v", err)
	}
	for i := range status[:3] {
		if got, err := registry.Authorize(fmt.Sprint(i), "default"); err != nil || got != "" {
			t.Fatalf("reimport restored an inactive key: %v", err)
		}
	}
	active, err := registry.Authenticate("3", "default")
	if err != nil || active.ID == "" || !slices.Equal(active.Models, []string{"model-a"}) {
		t.Fatalf("reimport changed the first MAG grant: %v", err)
	}
	if got, err := registry.Authorize("3", "other"); err != nil || got != "" {
		t.Fatalf("reimport broadened the first MAG grant: %v", err)
	}
}
