package cli_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/d1ys3nk0/mag/internal/cli"
	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func TestKeysOfflineLifecycle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	config := []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n  personal: {subscriptions: [main], strategy: round-robin}\n")
	if err := os.WriteFile(path, config, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_CONFIG", path)
	t.Setenv("MAG_HOME", filepath.Join(dir, "state"))
	run := func(args ...string) ([]byte, error) {
		var out, diagnostics bytes.Buffer
		err := cli.Run(t.Context(), append([]string{"keys"}, args...), &out, &diagnostics)
		if diagnostics.Len() != 0 {
			t.Fatal("unexpected key diagnostics")
		}
		return out.Bytes(), err
	}
	if _, err := run("create", "--name", "invalid", "--group", "missing"); err == nil {
		t.Fatal("accepted an unconfigured scope")
	}
	create := func(args ...string) (id, secret string) {
		t.Helper()
		out, err := run(append([]string{"create", "--name"}, args...)...)
		var created struct{ ID, Secret string }
		if err != nil || json.Unmarshal(out, &created) != nil || created.ID == "" || created.Secret == "" {
			t.Fatalf("create failed: %v", err)
		}
		return created.ID, created.Secret
	}
	service, serviceSecret := create("Service client", "--service", "--legacy-group", "default", "--group", "default")
	personal, personalSecret := create("Operator", "--group", "default", "--group", "personal")
	listed, err := run("list")
	if err != nil || !bytes.Contains(listed, []byte(service)) || !bytes.Contains(listed, []byte(personal)) ||
		bytes.Contains(listed, []byte(serviceSecret)) || bytes.Contains(listed, []byte(personalSecret)) {
		t.Fatalf("listing failed or exposed a secret: %v", err)
	}
	out, err := run("rotate", personal)
	var replacement struct {
		clientkey.Key
		Secret string
	}
	var grants []clientkey.Key
	if err != nil || json.Unmarshal(out, &replacement) != nil || json.Unmarshal(listed, &grants) != nil {
		t.Fatalf("rotation failed: %v", err)
	}
	for _, grant := range grants {
		if grant.ID == personal && (replacement.ID == personal || grant.OwnerID != replacement.OwnerID || grant.OwnerID == "" || replacement.Secret == "") {
			t.Fatal("rotation did not issue a replacement for the same owner")
		}
	}
	if _, err := run("revoke", service); err != nil {
		t.Fatal(err)
	}
	listed, err = run("list")
	if err != nil || bytes.Contains(listed, []byte(service)) || !bytes.Contains(listed, []byte(personal)) {
		t.Fatalf("revocation did not persist independently: %v", err)
	}
}

func TestKeysImportLiteLLMOffline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	config := []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n")
	if err := os.WriteFile(path, config, 0600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "state")
	t.Setenv("MAG_CONFIG", path)
	t.Setenv("MAG_HOME", state)
	token := "synthetic-client"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(token)))
	snapshot := []byte(fmt.Sprintf(`{"instance":"source-a","keys":[{"sha256":"%s","verified_user_id":"u1"}]}`, digest))
	export := filepath.Join(dir, "export.json")
	if err := os.WriteFile(export, snapshot, 0600); err != nil {
		t.Fatal(err)
	}
	var out, diagnostics bytes.Buffer
	args := []string{"keys", "import-litellm", "--file", export, "--group", "default", "--model", "test-model"}
	if err := cli.Run(t.Context(), args, &out, &diagnostics); err != nil || bytes.Contains(out.Bytes(), []byte(digest)) {
		t.Fatalf("import failed or printed the digest: %v", err)
	}
	registry := clientkey.Open(state)
	key, err := registry.Authenticate(token, "default")
	if err != nil || key.ID == "" || !slices.Equal(key.Models, []string{"test-model"}) {
		t.Fatalf("import did not publish its explicit model grant: %v", err)
	}
	control, err := registry.StartControl(registry.Revoke)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = control.Close() })
	if err := cli.Run(t.Context(), args, &out, &diagnostics); err == nil {
		t.Fatal("import ran while the server owned the state")
	}
}
