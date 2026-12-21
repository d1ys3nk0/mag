package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/stp/internal/config"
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
	if c.Server.Host != "127.0.0.1" || c.Server.Port != 8080 || c.Server.Auth.APIKeyEnv != "STP_API_KEY" {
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
