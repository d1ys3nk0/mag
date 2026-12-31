package cli_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/mag/internal/cli"
	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func TestKeysOfflineLifecycle(t *testing.T) {
	run, registry := identityCLI(t)
	if _, err := run("keys", "create", "--name", "invalid", "--user", "missing"); err == nil {
		t.Fatal("issued a credential for a nonexistent user")
	}
	if _, err := run("users", "create", "--name", "alice", "--groups-only", "default,personal"); err != nil {
		t.Fatal(err)
	}
	if _, err := run("users", "create", "--name", "service"); err != nil {
		t.Fatal(err)
	}
	type issued struct {
		clientkey.Key
		Secret string `json:"secret"`
	}
	create := func(args ...string) issued {
		t.Helper()
		out, err := run(append([]string{"keys", "create", "--name"}, args...)...)
		var created issued
		if err != nil || json.Unmarshal(out, &created) != nil || created.ID == "" || created.Secret == "" {
			t.Fatalf("create failed: %v", err)
		}
		return created
	}
	service := create("Service client", "--user", "service", "--service", "--legacy-group", "default", "--groups-only", "default")
	personal := create("Operator", "--user", "alice", "--models-deny", "premium")
	listed, err := run("keys", "list", "--user", "alice")
	if err != nil || !bytes.Contains(listed, []byte(personal.ID)) || bytes.Contains(listed, []byte(service.ID)) ||
		bytes.Contains(listed, []byte(service.Secret)) || bytes.Contains(listed, []byte(personal.Secret)) {
		t.Fatalf("listing failed or exposed a secret: %v", err)
	}
	if _, err := run("users", "update", "alice", "--name", "alice-dev", "--models-only", "base", "--models-deny", "premium"); err == nil {
		t.Fatal("accepted simultaneous allowlist and denylist")
	}
	if _, err := run("users", "update", "alice", "--name", "alice-dev", "--services-only", "mineru"); err != nil {
		t.Fatal(err)
	}
	if _, err := run("keys", "update", personal.ID, "--models-deny", ""); err != nil {
		t.Fatal(err)
	}
	authenticated, err := registry.Authenticate(personal.Secret, "personal")
	p := authenticated.EffectivePermissions()
	if err != nil || authenticated.ID != personal.ID || !p.Models.Allows("premium") || p.Services.Allows("video") {
		t.Fatalf("permissions did not clear or inherit as requested: %v", err)
	}
	out, err := run("keys", "rotate", personal.ID)
	var replacement issued
	if err != nil || json.Unmarshal(out, &replacement) != nil || replacement.ID == personal.ID ||
		replacement.UserID() != personal.UserID() || replacement.BudgetID() != personal.BudgetID() || replacement.Secret == "" {
		t.Fatalf("rotation failed to preserve identity and budget: %v", err)
	}
	if _, err := run("keys", "revoke", service.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := run("users", "delete", "alice-dev"); err != nil {
		t.Fatal(err)
	}
	listed, err = run("keys", "list")
	if err != nil || bytes.Contains(listed, []byte(service.ID)) || bytes.Contains(listed, []byte(personal.ID)) {
		t.Fatalf("revocation did not persist: %v", err)
	}
	if _, err := run("keys", "import-litellm"); err == nil {
		t.Fatal("removed import command succeeded")
	}
}

func TestIdentityInfoPeriods(t *testing.T) {
	run, _ := identityCLI(t)
	if _, err := run("users", "create", "--name", "--alice"); err != nil {
		t.Fatal(err)
	}
	out, err := run("keys", "create", "--name", "Personal", "--user", "--alice")
	var key struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	if err != nil || json.Unmarshal(out, &key) != nil || key.ID == "" {
		t.Fatalf("could not create key: %v", err)
	}
	if _, err := run("users", "update", "--alice", "--name", "--renamed"); err != nil {
		t.Fatal(err)
	}
	for _, identity := range [][2]string{{"users", "--renamed"}, {"keys", key.ID}} {
		for _, period := range []string{"hourly", "daily", "weekly", "monthly", "lifetime"} {
			raw, err := run(identity[0], "info", identity[1], "--period", period, "--json")
			var report struct {
				User  clientkey.User `json:"user"`
				Usage struct {
					Period string `json:"period"`
				} `json:"usage"`
			}
			if err != nil || json.Unmarshal(raw, &report) != nil || report.User.Name != "--renamed" || report.Usage.Period != period ||
				bytes.Contains(raw, []byte(key.Secret)) {
				t.Fatalf("info failed for %s/%s or exposed a credential: %v", identity[0], period, err)
			}
		}
	}
}

func identityCLI(t *testing.T) (func(...string) ([]byte, error), clientkey.Registry) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	config := []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n  personal: {subscriptions: [main], strategy: round-robin}\n")
	if err := os.WriteFile(path, config, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_CONFIG_PATH", path)
	t.Setenv("MAG_CONFIG_BSF", "")
	root := filepath.Join(dir, "state")
	t.Setenv("MAG_HOME", root)
	return func(args ...string) ([]byte, error) {
		var out, diagnostics bytes.Buffer
		err := cli.Run(t.Context(), args, &out, &diagnostics)
		if diagnostics.Len() != 0 {
			t.Fatal("unexpected key diagnostics")
		}
		return out.Bytes(), err
	}, clientkey.Open(root)
}
