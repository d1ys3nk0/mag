package clientkey_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/state"
)

func TestUserLifecycle(t *testing.T) {
	registry := clientkey.Open(t.TempDir())
	user, err := registry.CreateUser("alice", clientkey.Permissions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.CreateUser("alice", clientkey.Permissions{}); err == nil {
		t.Fatal("duplicate username was accepted")
	}
	key, token, err := registry.IssueUser("alice", "personal", clientkey.Permissions{}, false, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.UpdateUser("alice", "alice-renamed", func(p *clientkey.Permissions) {
		p.Groups.Deny = []string{"private"}
		p.Models.Deny = []string{"premium"}
		p.Services.Only = []string{"mineru"}
	}); err != nil {
		t.Fatal(err)
	}
	denied, err := registry.Authenticate(token, "private")
	if err != nil || denied.ID != "" {
		t.Fatalf("group restriction not applied: %v", err)
	}
	authenticated, err := registry.Authenticate(token, "default")
	if err != nil || authenticated.ID != key.ID || authenticated.UserID() != user.ID {
		t.Fatalf("renamed user lost identity or access: %v", err)
	}
	effective := authenticated.EffectivePermissions()
	if effective.Models.Allows("premium") || !effective.Models.Allows("standard") ||
		effective.Services.Allows("video") || !effective.Services.Allows("mineru") {
		t.Fatal("inherited restrictions were not applied")
	}
	rotated, rotatedToken, err := registry.Replace(key.ID, "")
	if err != nil || rotated.BudgetID() != key.BudgetID() {
		t.Fatalf("rotation lost shared budget: %v", err)
	}
	if err := registry.DeleteUser("alice-renamed"); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{token, rotatedToken} {
		got, err := registry.Authenticate(secret, "default")
		if err != nil || got.ID != "" {
			t.Fatalf("deleted user credential authenticated: %v", err)
		}
	}
	if _, err := registry.CreateUser("alice-renamed", clientkey.Permissions{}); err == nil {
		t.Fatal("deleted username was reused")
	}
}

func TestMigrationPreservesGrantsAndIdentity(t *testing.T) {
	root := t.TempDir()
	store, err := state.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	records := []string{
		legacyGrant("first", "owner", `["default"]`, `["alpha"]`, `["mineru"]`, ""),
		legacyGrant("second", "owner", `["premium"]`, `["bravo"]`, "null", ""),
		legacyGrant("retired", "owner", `["retired"]`, "null", "null", `,"revoked":true`),
		legacyGrant("blocked", "blocked-owner", `["default"]`, "null", "null", `,"blocked":true`),
		legacyGrant("expired", "expired-owner", `["default"]`, "null", "null", `,"expires_at":"2000-01-01T00:00:00Z"`),
		legacyGrant("ownerless", "", `["default"]`, "null", `[]`, ""),
	}
	raw := []byte(fmt.Sprintf("[%s,%s,%s,%s,%s,%s]", records[0], records[1], records[2], records[3], records[4], records[5]))
	if err := store.Update(t.Context(), "client-keys", "grants", func([]byte) ([]byte, error) { return raw, nil }); err != nil {
		t.Fatal(err)
	}
	registry := clientkey.FromStore(root, store)
	for range 2 {
		if err := registry.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	first, err := registry.Authenticate("first-token", "default")
	if err != nil || first.ID != "first" || first.UserID() != "owner" {
		t.Fatalf("imported credential lost authentication or identity: %v", err)
	}
	keyJSON, err := json.Marshal(first)
	var metadata struct {
		BudgetID string `json:"budget_id"`
	}
	if err != nil || json.Unmarshal(keyJSON, &metadata) != nil || metadata.BudgetID != "first" {
		t.Fatalf("migrated key JSON omitted its budget ID: %v", err)
	}
	effective := first.EffectivePermissions()
	if !effective.Models.Allows("alpha") || effective.Models.Allows("bravo") ||
		!effective.Services.Allows("mineru") || effective.Services.Allows("other") {
		t.Fatal("migration expanded or narrowed the original credential")
	}
	user, err := registry.UserByID("owner")
	if err != nil || !user.Permissions.Groups.Allows("default") || !user.Permissions.Groups.Allows("premium") ||
		user.Permissions.Groups.Allows("retired") || !user.Permissions.Services.Allows("other") || user.CreatedAt != nil {
		t.Fatalf("unexpected migrated user permissions or timestamp: %+v, %v", user, err)
	}
	ownerless, err := registry.Authenticate("ownerless-token", "default")
	if err != nil || ownerless.ID != "ownerless" || ownerless.OwnerID != "" || ownerless.UserID() != "legacy:ownerless" ||
		ownerless.EffectivePermissions().Services.Allows("mineru") {
		t.Fatalf("ownerless key lost affinity or explicit empty grant: %v", err)
	}
	ownerlessUser, err := registry.UserByID(ownerless.UserID())
	if err != nil {
		t.Fatal(err)
	}
	additional, token, err := registry.IssueUser(ownerlessUser.Name, "Additional", clientkey.Permissions{}, false, "", "")
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := registry.Authenticate(token, "default")
	if err != nil || admitted.ID != additional.ID || admitted.UserID() != ownerless.UserID() || admitted.BudgetID() == ownerless.BudgetID() {
		t.Fatalf("new key lost the legacy affinity owner or reused the old key budget: %v", err)
	}
	for _, id := range []string{"blocked-owner", "expired-owner"} {
		inactive, err := registry.UserByID(id)
		if err != nil || inactive.Permissions.Groups.Allows("default") || inactive.Permissions.Models.Allows("alpha") {
			t.Fatalf("inactive keys contributed permissions: %v", err)
		}
	}
	expired, err := registry.Key("expired")
	if err != nil || expired.ExpiresAt == nil || !expired.ExpiresAt.Before(time.Now()) {
		t.Fatalf("expiration lost during migration: %v", err)
	}
}

func legacyGrant(id, owner, groups, models, services, extra string) string {
	digest := sha256.Sum256([]byte(id + "-token"))
	return fmt.Sprintf(`{"id":%q,"name":"Duplicate name","owner_id":%q,"groups":%s,"models":%s,"services":%s,"sha256":"%x","litellm_instance":"legacy"%s}`,
		id, owner, groups, models, services, digest, extra)
}
