package cli_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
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
	base62 := regexp.MustCompile(`^[A-Za-z0-9]{43}$`)
	if !base62.MatchString(personal.Secret) {
		t.Fatal("default secret must contain 43 ASCII letters and digits")
	}
	empty := create("Empty prefix", "--user", "alice", "--prefix", "")
	if !base62.MatchString(empty.Secret) {
		t.Fatal("an empty prefix must produce the default format")
	}
	for _, prefix := range []string{"team-", "team_", "tëam", "team ", " team", "team."} {
		if _, err := run("keys", "create", "--name", "Invalid prefix", "--user", "alice", "--prefix", prefix); err == nil || !strings.Contains(err.Error(), "ASCII") {
			t.Fatal("create must reject invalid prefix characters with an explanation")
		}
	}
	prefixed := create("Team key", "--user", "alice", "--prefix", "TeAm9")
	suffix, matched := strings.CutPrefix(prefixed.Secret, "TeAm9")
	if !matched || !base62.MatchString(suffix) {
		t.Fatal("create did not prepend the exact prefix to a 43-character secret")
	}
	if key, err := registry.Authenticate(prefixed.Secret, "personal"); err != nil || key.ID != prefixed.ID {
		t.Fatal("prefixed credential did not authenticate")
	}
	if key, err := registry.Authenticate(suffix, "personal"); err != nil || key.ID != "" {
		t.Fatal("credential authenticated without its prefix")
	}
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
	if _, err := run("keys", "rotate", personal.ID, "--prefix", "bad-prefix"); err == nil || !strings.Contains(err.Error(), "ASCII") {
		t.Fatal("rotate must reject invalid prefix characters with an explanation")
	}
	out, err := run("keys", "rotate", personal.ID, "--prefix", "TeAm9")
	var replacement issued
	if err != nil || json.Unmarshal(out, &replacement) != nil || replacement.ID == personal.ID ||
		replacement.UserID() != personal.UserID() || replacement.BudgetID() != personal.BudgetID() || replacement.Secret == "" {
		t.Fatalf("rotation failed to preserve identity and budget: %v", err)
	}
	suffix, matched = strings.CutPrefix(replacement.Secret, "TeAm9")
	if !matched || !base62.MatchString(suffix) {
		t.Fatal("rotation did not use the requested prefix")
	}
	for _, issued := range []issued{personal, replacement} {
		if key, err := registry.Authenticate(issued.Secret, "personal"); err != nil || key.ID != issued.ID {
			t.Fatal("both credentials must work during rotation")
		}
	}
	if _, err := run("keys", "revoke", personal.ID); err != nil {
		t.Fatal(err)
	}
	if key, err := registry.Authenticate(personal.Secret, "personal"); err != nil || key.ID != "" {
		t.Fatal("revoked credential still authenticates")
	}
	if key, err := registry.Authenticate(replacement.Secret, "personal"); err != nil || key.ID != replacement.ID {
		t.Fatal("revoking the original disabled its replacement")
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
