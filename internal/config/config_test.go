package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	if c.Server.Host != "127.0.0.1" || c.Server.Port != 8080 || c.Server.ShutdownTimeout != 15*time.Minute {
		t.Fatalf("unexpected defaults: %+v", c.Server)
	}
	p := c.Groups["default"].Models
	if p == nil || !p.Allows("gpt-5") || !p.Allows("o12") || p.Allows("xo12") {
		t.Fatal("unexpected model policy")
	}
}

func TestRejectsUnsafeModelCatalogPaths(t *testing.T) {
	for _, catalog := range []string{"https://other.example/models", "../models", "/models", "models?x=1", "models/%2e%2e"} {
		t.Run(catalog, func(t *testing.T) {
			data := "upstreams:\n  inference:\n    provider: openai-compatible\n    base_url: https://example.com/v1\n    unauthenticated: true\n    model_catalogs: {embedding: '" + catalog + "'}\n    models:\n      embed: {type: embedding}\ngroups:\n  local: {strategy: round-robin, upstreams: [inference]}\n"
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load(path); err == nil {
				t.Fatal("unsafe catalog path accepted")
			}
		})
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

func TestLoadLocalAndMixedGroups(t *testing.T) {
	const document = `
---

metrics:
  bearer_token_env: MAG_TEST_METRICS
subscriptions:
  work: {provider: chatgpt}
upstreams:
  inference:
    provider: openai-compatible
    base_url: https://inference.example.com/v1
    api_key_env: MAG_TEST_INFERENCE
    wire_api: responses
    models:
      org/qwen-4:
        display_name: Qwen
        context_window: 262144
        reasoning_efforts: [low, medium, high]
        default_reasoning_effort: low
        input_modalities: [text]
        tools: true
groups:
  local:
    upstreams: [inference]
    strategy: round-robin
  codex:
    subscriptions: [work]
    upstreams: [inference]
    strategy: round-robin
    models: {only: [gpt-5, org/qwen-4]}
`
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(document), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	upstream := cfg.Upstreams["inference"]
	model := upstream.Models["org/qwen-4"]
	if upstream.APIKeyEnv != "MAG_TEST_INFERENCE" || cfg.Metrics.BearerTokenEnv != "MAG_TEST_METRICS" || model.ContextWindow != 262144 || !model.Tools || len(cfg.Groups["local"].Upstreams) != 1 {
		t.Fatal("upstream, model, group, or secret source was lost during load")
	}
	cases := map[string]string{
		"unknown upstream":          strings.Replace(document, "[inference]", "[unconfigured]", 1),
		"duplicate upstream":        strings.Replace(document, "[inference]", "[inference, inference]", 1),
		"upstream credentials URL":  strings.Replace(document, "https://inference", "https://account:placeholder@inference", 1),
		"upstream query":            strings.Replace(document, "example.com/v1", "example.com/v1?destination=external", 1),
		"upstream fragment":         strings.Replace(document, "example.com/v1", "example.com/v1#other", 1),
		"invalid reason effort":     strings.Replace(document, "medium", "invalid", 1),
		"unknown default effort":    strings.Replace(document, "default_reasoning_effort: low", "default_reasoning_effort: minimal", 1),
		"invalid context size":      strings.Replace(document, "262144", "-1", 1),
		"both upstream secrets":     strings.Replace(document, "api_key_env: MAG_TEST_INFERENCE", "api_key_env: MAG_TEST_INFERENCE\n    api_key_file: /run/secrets/inference", 1),
		"missing upstream secret":   strings.Replace(document, "    api_key_env: MAG_TEST_INFERENCE\n", "", 1),
		"empty upstream secret ref": strings.Replace(document, "MAG_TEST_INFERENCE", "''", 1),
		"empty metrics secret ref":  strings.Replace(document, "MAG_TEST_METRICS", "''", 1),
		"bad env name":              strings.Replace(document, "MAG_TEST_INFERENCE", "'INFERENCE KEY'", 1),
		"no explicit mixed models":  strings.Replace(document, "    models: {only: [gpt-5, org/qwen-4]}\n", "", 1),
		"regex mixed models":        strings.Replace(document, "only: [gpt-5, org/qwen-4]", "only: [{regex: 'gpt-.*'}]", 1),
		"deny mixed models":         strings.Replace(document, "only: [gpt-5, org/qwen-4]", "deny: [blocked]", 1),
	}
	for name, invalid := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load(path); err == nil {
				t.Fatal("invalid configuration accepted")
			} else if strings.Contains(err.Error(), "account:placeholder") {
				t.Fatal("invalid configuration disclosed URL credentials")
			}
		})
	}
}

func TestResponsesHTTPCompatibilityConfiguration(t *testing.T) {
	const document = "subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  adapter:\n    subscriptions: [main]\n    strategy: round-robin\n"

	for _, tc := range []struct {
		name      string
		settings  string
		want      bool
		wantError string
	}{
		{name: "default"},
		{name: "canonical", settings: "    responses_http_compat: true\n", want: true},
		{name: "unknown group setting", settings: "    unsupported_setting: true\n", wantError: "field unsupported_setting not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(document+tc.settings), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected configuration error containing %q, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(cfg.Groups["adapter"])
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(encoded, &fields); err != nil {
				t.Fatal(err)
			}
			if (string(fields["responses_http_compat"]) == "true") != tc.want {
				t.Fatalf("unexpected compatibility settings in %s", encoded)
			}
		})
	}
}

func TestLocalGroupWithTwoInferenceServers(t *testing.T) {
	const document = `
---

upstreams:
  first:
    provider: openai-compatible
    base_url: http://127.0.0.1:8081/v1
    unauthenticated: true
    wire_api: responses
    models:
      first-model: {context_window: 8192}
  second:
    provider: openai-compatible
    base_url: https://inference.example.com/v1
    api_key_file: /run/secrets/inference
    wire_api: responses
    models:
      second-model: {context_window: 8192}
groups:
  locals:
    upstreams: [first, second]
    strategy: round-robin
`
	for _, tc := range []struct {
		name      string
		yaml      string
		wantError string
	}{
		{name: "local only", yaml: document},
		{
			name:      "ambiguous model owner",
			yaml:      strings.Replace(document, "second-model", "first-model", 1),
			wantError: "owned by both upstreams",
		},
		{
			name:      "compatibility mode unavailable",
			yaml:      document + "    responses_http_compat: true\n",
			wantError: "responses_http_compat",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected configuration error containing %q, got %v", tc.wantError, err)
				}
			} else if err != nil || len(cfg.Subscriptions) != 0 || !cfg.Upstreams["first"].Unauthenticated {
				t.Fatalf("expected unauthenticated local-only group configuration, got %v", err)
			}
		})
	}
}

func TestMetricsSecretFileReferenceMustBeNonemptyString(t *testing.T) {
	const document = `
---

subscriptions:
  work: {provider: chatgpt}
groups:
  codex: {subscriptions: [work], strategy: round-robin}
metrics:
  listen: 127.0.0.1:9090
`
	for _, tc := range []struct {
		name      string
		field     string
		wantError bool
	}{
		{name: "omitted"},
		{name: "file", field: "/run/secrets/metrics"},
		{name: "empty", field: "''", wantError: true},
		{name: "blank", field: "'  '", wantError: true},
		{name: "null", field: "null", wantError: true},
		{name: "number", field: "35871189", wantError: true},
		{name: "list", field: "[fixture-sensitive-value]", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := document
			if tc.field != "" {
				data += "  bearer_token_file: " + tc.field + "\n"
			}
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if tc.wantError {
				if err == nil || !strings.Contains(err.Error(), "bearer_token_file") ||
					strings.Contains(err.Error(), "fixture-sensitive-value") || strings.Contains(err.Error(), "35871189") {
					t.Fatal("invalid secret reference was accepted, disclosed, or rejected without naming the field")
				}
			} else if err != nil || cfg.Metrics.BearerTokenFile != tc.field {
				t.Fatalf("valid optional reference was rejected: %v", err)
			}
		})
	}
}
