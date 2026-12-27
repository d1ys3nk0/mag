package credential_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/credential"
	"github.com/zalando/go-keyring"
)

func TestMigrationRejectsBusySourceAndExistingDestination(t *testing.T) {
	stp, mag := migrationHomes(t)
	seed(t, stp, "file", "synthetic active")
	lockDir := filepath.Join(stp, "locks")
	if err := os.Mkdir(lockDir, 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(lockDir, "work.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err == nil {
		t.Fatal("migration ran while a legacy account lock was held")
	}
	assertCredential(t, stp, "synthetic active")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	seed(t, mag, "file", "synthetic conflicting")
	if err := credential.Migrate(stp, mag, false); err == nil {
		t.Fatal("migration accepted a populated destination")
	}
	assertCredential(t, stp, "synthetic active")
	assertCredential(t, mag, "synthetic conflicting")
}

func TestMigrationResumesMixedStateAndPreservesCurrentBindings(t *testing.T) {
	keyring.MockInit()
	defer keyring.MockRestore()
	stp, mag := migrationHomes(t)
	seed(t, stp, "file", "synthetic file credential")
	t.Setenv("MAG_CREDENTIAL_STORE", "keyring")
	secret := []byte("synthetic original keyring credential")
	if err := credential.New(stp, "other").Save(secret); err != nil {
		t.Fatal(err)
	}
	// The pinned STP uses the same envelope with a different service name.
	ciphertext, err := os.ReadFile(filepath.Join(stp, "credentials", "other.json"))
	if err != nil {
		t.Fatal(err)
	}
	copySTPKey(t, stp, "other", false)
	binding := affinity.Binding{Subscription: "other", Account: "synthetic"}
	bind(t, stp, "old-thread", binding)
	blocker := filepath.Join(stp, "affinity", "unrecognized")
	if err := os.WriteFile(blocker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err == nil {
		t.Fatal("expected transfer to stop before publishing the unrecognized binding data")
	}
	for _, home := range []string{stp, mag} {
		if info, err := os.Stat(filepath.Join(home, "credentials")); err != nil || info.IsDir() {
			t.Fatalf("interrupted credential state can be accessed: %v", err)
		}
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err != nil {
		t.Fatal(err)
	}
	assertCredential(t, mag, "synthetic file credential")
	actual, err := os.ReadFile(filepath.Join(mag, "credentials", "other.json"))
	if err != nil || !bytes.Equal(actual, ciphertext) {
		t.Fatalf("destination did not preserve the encrypted envelope: %v", err)
	}
	assertBinding(t, mag, "old-thread", binding)
	bind(t, mag, "new-thread", affinity.Binding{Subscription: "work", Account: "new"})
	if err := credential.New(mag, "other").Save([]byte("synthetic rotated keyring credential")); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, true); err != nil {
		t.Fatal(err)
	}
	assertBinding(t, stp, "old-thread", binding)
	assertBinding(t, stp, "new-thread", affinity.Binding{Subscription: "work", Account: "new"})
	assertCredential(t, stp, "synthetic file credential")
	copySTPKey(t, stp, "other", true)
	got, err := credential.New(stp, "other").Load()
	if err != nil || !bytes.Equal(got, []byte("synthetic rotated keyring credential")) {
		t.Fatalf("rollback did not restore rotated keyring credential: %v", err)
	}
	if _, err := keyring.Get("mag", testStoreKey(mag, "other")); !errors.Is(err, keyring.ErrNotFound) {
		t.Fatal("MAG keyring entry was not retired")
	}
}

func migrationHomes(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	return filepath.Join(root, "stp"), filepath.Join(root, "mag")
}

func seed(t *testing.T, root, backend, data string) {
	t.Helper()
	t.Setenv("MAG_CREDENTIAL_STORE", backend)
	if err := credential.New(root, "work").Save([]byte(data)); err != nil {
		t.Fatal(err)
	}
}

func assertCredential(t *testing.T, root, want string) {
	t.Helper()
	data, err := credential.New(root, "work").Load()
	if err != nil || string(data) != want {
		t.Fatalf("credential mismatch: %v", err)
	}
}

func copySTPKey(t *testing.T, root, name string, toMAG bool) {
	t.Helper()
	from, to := "mag", "stp"
	if toMAG {
		from, to = to, from
	}
	id := testStoreKey(root, name)
	key, err := keyring.Get(from, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyring.Set(to, id, key); err != nil {
		t.Fatal(err)
	}
	if err := keyring.Delete(from, id); err != nil {
		t.Fatal(err)
	}
}

func bind(t *testing.T, root, thread string, binding affinity.Binding) {
	t.Helper()
	_, err := affinity.New(root).Reconcile("pool", thread, "", func(*affinity.Binding) (affinity.Binding, error) {
		return binding, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func assertBinding(t *testing.T, root, thread string, want affinity.Binding) {
	t.Helper()
	got, err := affinity.New(root).Reconcile("pool", thread, "", func(existing *affinity.Binding) (affinity.Binding, error) {
		if existing == nil {
			return affinity.Binding{}, errors.New("binding missing")
		}
		return *existing, nil
	})
	if err != nil || got != want {
		t.Fatalf("binding was not preserved: %v", err)
	}
}

func testStoreKey(root, name string) string {
	sum := sha256.Sum256([]byte(root))
	return hex.EncodeToString(sum[:]) + ":" + name
}

func TestMigrationRejectsExistingDestinationKey(t *testing.T) {
	keyring.MockInit()
	defer keyring.MockRestore()
	stp, mag := migrationHomes(t)
	seed(t, stp, "keyring", "synthetic original")
	copySTPKey(t, stp, "work", false)
	if err := keyring.Set("mag", testStoreKey(mag, "work"), "synthetic conflicting key"); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err == nil {
		t.Fatal("migration accepted a conflicting destination key")
	}
	if got, err := keyring.Get("mag", testStoreKey(mag, "work")); err != nil || got != "synthetic conflicting key" {
		t.Fatalf("destination key changed: %v", err)
	}
	copySTPKey(t, stp, "work", true)
	assertCredential(t, stp, "synthetic original")
}

func TestMigrationPreservesModesAcrossImmediateRollback(t *testing.T) {
	stp, mag := migrationHomes(t)
	seed(t, stp, "file", "synthetic original")
	binding := affinity.Binding{Subscription: "work", Account: "synthetic"}
	bind(t, stp, "old-thread", binding)
	modes := map[string]os.FileMode{
		"credentials":              0710,
		"credentials/work.backend": 0640,
		"credentials/work.json":    0640,
		"affinity":                 0710,
	}
	for path, mode := range modes {
		if err := os.Chmod(filepath.Join(stp, path), mode); err != nil {
			t.Fatal(err)
		}
	}
	for _, rollback := range []bool{false, true, true} {
		if err := credential.Migrate(stp, mag, rollback); err != nil {
			t.Fatal(err)
		}
		current := mag
		if rollback {
			current = stp
		}
		assertCredential(t, current, "synthetic original")
		assertBinding(t, current, "old-thread", binding)
		for path, mode := range modes {
			info, err := os.Stat(filepath.Join(current, path))
			if err != nil || info.Mode().Perm() != mode {
				t.Fatalf("permissions changed for %s: %v", path, err)
			}
		}
	}
}

func TestMigrationResumesAfterLockNamespaceExchange(t *testing.T) {
	stp, mag := migrationHomes(t)
	seed(t, stp, "file", "synthetic original")
	staged := filepath.Join(stp, ".mag-transfer-locks")
	if err := os.Mkdir(staged, 0700); err != nil {
		t.Fatal(err)
	}
	lock := filepath.Join(staged, "new-account.lock")
	f, err := os.Create(lock)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	original, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stp, "locks"), []byte("State offline for STP/MAG transfer\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err == nil {
		t.Fatal("migration accepted a held lock in the exchanged namespace")
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := credential.Migrate(stp, mag, false); err != nil {
		t.Fatal(err)
	}
	preserved, err := os.Stat(filepath.Join(stp, "locks", "new-account.lock"))
	if err != nil || !os.SameFile(original, preserved) {
		t.Fatalf("lock inode changed: %v", err)
	}
	assertCredential(t, mag, "synthetic original")
}

func TestMigrationResumesPublishedJournalWithoutReplayingSnapshot(t *testing.T) {
	stp, mag := migrationHomes(t)
	seed(t, stp, "file", "synthetic original")
	if err := credential.Migrate(stp, mag, false); err != nil {
		t.Fatal(err)
	}
	seed(t, mag, "file", "synthetic rotated")
	snapshot := filepath.Join(stp, ".mag-transfer-source")
	if err := os.Mkdir(snapshot, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		".mag-transfer.json":                `{"Rollback":false,"Phase":"published"}`,
		".mag-transfer-source/work.backend": "file",
		".mag-transfer-source/work.json":    "synthetic original",
	} {
		if err := os.WriteFile(filepath.Join(stp, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := credential.Migrate(stp, mag, false); err != nil {
		t.Fatal(err)
	}
	assertCredential(t, mag, "synthetic rotated")
	if _, err := os.Stat(snapshot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("published source snapshot was not retired: %v", err)
	}
}

func TestAliasMigrationRestoresLatestCredentialsAndAllBindingScopes(t *testing.T) {
	keyring.MockInit()
	defer keyring.MockRestore()
	for _, backend := range []string{"file", "keyring"} {
		t.Run(backend, func(t *testing.T) {
			stp, mag := migrationHomes(t)
			t.Setenv("MAG_CREDENTIAL_STORE", backend)
			if err := credential.New(stp, "main").Save([]byte("original session")); err != nil {
				t.Fatal(err)
			}
			if backend == "keyring" {
				copySTPKey(t, stp, "main", false)
			}
			legacy := affinity.Binding{Subscription: "main", Account: "same-account"}
			bind(t, stp, "legacy-thread", legacy)
			if err := affinity.New(stp).Put("default", "untyped", legacy); err != nil {
				t.Fatal(err)
			}
			if err := credential.MigrateAlias(stp, mag, false, "main", "wrk01"); err != nil {
				t.Fatal(err)
			}
			store := credential.New(mag, "wrk01")
			got, err := store.Load()
			if err != nil || string(got) != "original session" {
				t.Fatalf("renamed credential mismatch: %v", err)
			}
			if err := store.Save([]byte("refreshed session")); err != nil {
				t.Fatal(err)
			}
			if err := credential.MigrateAlias(stp, mag, false, "main", "unexpected"); err == nil {
				t.Fatal("completed transfer accepted a conflicting mapping")
			}
			if err := credential.Migrate(stp, mag, false); err != nil {
				t.Fatal(err)
			}
			current := affinity.Binding{Subscription: "wrk01", Account: legacy.Account}
			assertBinding(t, mag, "legacy-thread", current)
			if b, ok, err := affinity.New(mag).Get("default", "untyped"); err != nil || !ok || b != current {
				t.Fatalf("untyped legacy record was lost: %v", err)
			}

			owned := func(home string, binding affinity.Binding) affinity.Binding {
				t.Helper()
				b, err := affinity.New(home).ReconcileOwner(t.Context(), "default", "owner", "new", "", func(existing *affinity.Binding) (affinity.Binding, error) {
					if existing != nil {
						return *existing, nil
					}
					if binding == (affinity.Binding{}) {
						return affinity.Binding{}, errors.New("missing owner binding")
					}
					return binding, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			owned(mag, current)
			if err := credential.Migrate(stp, mag, true); err != nil {
				t.Fatal(err)
			}
			if backend == "keyring" {
				copySTPKey(t, stp, "main", true)
			}
			got, err = credential.New(stp, "main").Load()
			if err != nil || string(got) != "refreshed session" {
				t.Fatalf("rollback did not restore the latest credential: %v", err)
			}
			if backend == "keyring" {
				copySTPKey(t, stp, "main", false)
			}
			assertBinding(t, stp, "legacy-thread", legacy)
			if b := owned(stp, affinity.Binding{}); b != legacy {
				t.Fatalf("rollback lost or changed the scope: %+v", b)
			}
			if err := credential.Migrate(stp, mag, false); err != nil {
				t.Fatal(err)
			}
			if b := owned(mag, affinity.Binding{}); b != current {
				t.Fatalf("subsequent transfer lost or changed the scope: %+v", b)
			}
		})
	}
}

func TestAliasCollisionLeavesOriginalCredentialAccessible(t *testing.T) {
	stp, mag := migrationHomes(t)
	seed(t, stp, "file", "synthetic active")
	bind(t, stp, "existing", affinity.Binding{Subscription: "wrk01", Account: "unrelated"})
	if err := credential.MigrateAlias(stp, mag, false, "work", "wrk01"); err == nil {
		t.Fatal("migration would conflate two aliases on rollback")
	}
	assertCredential(t, stp, "synthetic active")
	if err := credential.MigrateAlias(stp, mag, false, "work", "wrk02"); err != nil {
		t.Fatal(err)
	}
	assertBinding(t, mag, "existing", affinity.Binding{Subscription: "wrk01", Account: "unrelated"})
}
