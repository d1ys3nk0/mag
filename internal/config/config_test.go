package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/config"
)

func TestLoadDefaultsAndModelPolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := []byte("subscriptions:\n  main:\n    provider: chatgpt\ngroups:\n  default:\n    subscriptions: [main]\n    strategy: round-robin\n    models:\n      only: [gpt-5, {regex: 'o[0-9]+'}]\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Server.Host != "127.0.0.1" || c.Server.Port != 8080 {
		t.Fatalf("unexpected defaults: %+v", c.Server)
	}
	p := c.Groups["default"].Models
	if p == nil || !p.Allows("gpt-5") || !p.Allows("o12") || p.Allows("xo12") {
		t.Fatal("unexpected model policy")
	}
}

func TestRejectsInvalidModelsWithGroupContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  work:\n    subscriptions: [main]\n    strategy: round-robin\n    models:\n      only: [{regex: '['}]\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	_, err := config.Load(path)
	if err == nil || !strings.Contains(err.Error(), "work") || !strings.Contains(err.Error(), "[0]") {
		t.Fatalf("missing group/index context: %v", err)
	}
}

func TestRejectInvalidConfigurations(t *testing.T) {
	base := "subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default:\n    subscriptions: [main]\n    strategy: round-robin\n"
	cases := map[string]string{
		"unknown field":          base + "    surprise: true\n",
		"duplicate key":          base + "    strategy: round-robin\n",
		"unknown subscription":   strings.Replace(base, "[main]", "[missing]", 1),
		"duplicate subscription": strings.Replace(base, "[main]", "[main, main]", 1),
		"invalid group":          strings.Replace(base, "default:", "Bad_group:", 1),
		"unsupported provider":   strings.Replace(base, "chatgpt", "other", 1),
		"unsupported strategy":   strings.Replace(base, "round-robin", "random", 1),
		"both rules":             base + "    models: {only: [a], deny: [b]}\n",
		"empty rule":             base + "    models: {only: []}\n",
		"duplicate model":        base + "    models: {only: [a, a]}\n",
		"empty-matching regex":   base + "    models: {only: [{regex: 'a*'}]}\n",
		"null models":            base + "    models: null\n",
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load(path); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}

func TestDenyModelsAndJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default:\n    subscriptions: [main]\n    strategy: round-robin\n    models: {deny: [blocked, {regex: 'o[0-9]+'}]}\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	models := cfg.Groups["default"].Models
	if models.Allows("blocked") || models.Allows("o12") || !models.Allows("xo12") {
		t.Fatal("unexpected deny behavior")
	}
	encoded, err := json.Marshal(models)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != `{"deny":["blocked",{"regex":"o[0-9]+"}]}` {
		t.Fatalf("unexpected model JSON %s", encoded)
	}
}

func TestRetiredAuthConfigurationHasMigrationGuidance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("server:\n  auth: {enabled: true, api_key_env: OLD}\nsubscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := config.Load(path)
	if err == nil || !strings.Contains(err.Error(), "mag keys create") {
		t.Fatalf("expected migration guidance, got %v", err)
	}
}
