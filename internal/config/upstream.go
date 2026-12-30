package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode"

	"github.com/d1ys3nk0/mag/internal/secret"
	"go.yaml.in/yaml/v3"
)

type Upstream struct {
	Provider        string            `yaml:"provider" json:"provider"`
	BaseURL         string            `yaml:"base_url" json:"base_url"`
	APIKeyEnv       string            `yaml:"api_key_env" json:"api_key_env,omitempty"`
	APIKeyFile      string            `yaml:"api_key_file" json:"api_key_file,omitempty"`
	Unauthenticated bool              `yaml:"unauthenticated" json:"unauthenticated,omitempty"`
	WireAPI         string            `yaml:"wire_api" json:"wire_api"`
	ModelCatalogs   map[string]string `yaml:"model_catalogs" json:"model_catalogs,omitempty"`
	Models          map[string]Model  `yaml:"models" json:"models"`
}

type Model struct {
	Type                   string   `yaml:"type" json:"type,omitempty"`
	Operations             []string `yaml:"operations" json:"operations,omitempty"`
	DisplayName            string   `yaml:"display_name" json:"display_name"`
	ContextWindow          int      `yaml:"context_window" json:"context_window"`
	ReasoningEfforts       []string `yaml:"reasoning_efforts" json:"reasoning_efforts,omitempty"`
	DefaultReasoningEffort string   `yaml:"default_reasoning_effort" json:"default_reasoning_effort,omitempty"`
	InputModalities        []string `yaml:"input_modalities" json:"input_modalities,omitempty"`
	Tools                  bool     `yaml:"tools" json:"tools"`
}

func (u Upstream) validate() error {
	if u.Provider != "openai-compatible" {
		return errors.New("provider must be openai-compatible")
	}
	if u.WireAPI != "" && u.WireAPI != "responses" {
		return errors.New("wire_api must be omitted or responses")
	}
	if err := validBaseURL(u.BaseURL); err != nil {
		return err
	}
	for kind, catalog := range u.ModelCatalogs {
		if kind != "chat" && kind != "embedding" && kind != "transcription" {
			return fmt.Errorf("unsupported model catalog type %q", kind)
		}
		for _, segment := range strings.Split(catalog, "/") {
			if segment == "" || segment == "." || segment == ".." || strings.IndexFunc(segment, func(r rune) bool {
				return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.')
			}) >= 0 {
				return fmt.Errorf("model catalog %q must be a relative path under base_url", kind)
			}
		}
	}
	if err := secret.Validate(u.APIKeyEnv, u.APIKeyFile); err != nil {
		return fmt.Errorf("API key: %w", err)
	}
	hasKeySource := u.APIKeyEnv != "" || u.APIKeyFile != ""
	if hasKeySource == u.Unauthenticated {
		return errors.New("choose exactly one of api_key_env, api_key_file, or unauthenticated: true")
	}
	if len(u.Models) == 0 {
		return errors.New("models must not be empty")
	}
	for id, model := range u.Models {
		if id == "" || strings.IndexFunc(id, invalidModelIDRune) >= 0 {
			return errors.New("model IDs must be nonempty and contain no whitespace or control characters")
		}
		if err := model.validate(); err != nil {
			return fmt.Errorf("model %q: %w", id, err)
		}
	}
	return nil
}

func validBaseURL(raw string) error {
	base, err := url.Parse(raw)
	if err != nil || (base.Scheme != "https" && base.Scheme != "http") || base.Hostname() == "" || base.User != nil ||
		base.RawQuery != "" || base.ForceQuery || strings.Contains(raw, "#") {
		return errors.New("base_url must be an absolute HTTP or HTTPS URL without credentials, query, or fragment")
	}
	if port := base.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number < 1 || number > 65535 {
			return errors.New("base_url must have a valid port")
		}
	}
	return nil
}

func invalidModelIDRune(r rune) bool {
	return unicode.IsSpace(r) || unicode.IsControl(r)
}

// Supports reports whether a configured model can serve the requested native operation.
func (m Model) Supports(path string) bool {
	operation := map[string]string{"/v1/responses": "responses", "/v1/responses/compact": "responses_compact", "/v1/chat/completions": "chat_completions", "/v1/embeddings": "embeddings", "/v1/audio/transcriptions": "transcriptions"}[path]
	if operation == "" {
		return false
	}
	if len(m.Operations) > 0 {
		for _, candidate := range m.Operations {
			if candidate == operation {
				return true
			}
		}
		return false
	}
	switch m.Type {
	case "", "chat":
		return operation == "responses" || operation == "responses_compact" || operation == "chat_completions"
	case "embedding":
		return operation == "embeddings"
	case "transcription":
		return operation == "transcriptions"
	}
	return false
}

func (m Model) validate() error {
	switch m.Type {
	case "", "chat", "embedding", "transcription":
	default:
		return fmt.Errorf("unsupported model type %q", m.Type)
	}
	seenOps := map[string]bool{}
	for _, op := range m.Operations {
		if seenOps[op] {
			return fmt.Errorf("duplicate operation %q", op)
		}
		seenOps[op] = true
		valid := (m.Type == "" || m.Type == "chat") && (op == "responses" || op == "responses_compact" || op == "chat_completions") || m.Type == "embedding" && op == "embeddings" || m.Type == "transcription" && op == "transcriptions"
		if !valid {
			return fmt.Errorf("operation %q incompatible with model type", op)
		}
	}
	if (m.Type == "" || m.Type == "chat") && m.ContextWindow < 1 {
		return errors.New("context_window must be positive")
	}
	seen := map[string]bool{}
	for _, effort := range m.ReasoningEfforts {
		switch effort {
		case "none", "minimal", "low", "medium", "high", "xhigh":
		default:
			return fmt.Errorf("unsupported reasoning effort %q", effort)
		}
		if seen[effort] {
			return fmt.Errorf("duplicate reasoning effort %q", effort)
		}
		seen[effort] = true
	}
	if len(seen) > 0 && !seen[m.DefaultReasoningEffort] || len(seen) == 0 && m.DefaultReasoningEffort != "" {
		return errors.New("default_reasoning_effort must be one of reasoning_efforts when reasoning is configured")
	}

	seen = map[string]bool{}
	for _, modality := range m.InputModalities {
		if modality != "text" && modality != "image" {
			return fmt.Errorf("unsupported input modality %q", modality)
		}
		if seen[modality] {
			return fmt.Errorf("duplicate input modality %q", modality)
		}
		seen[modality] = true
	}
	if len(seen) > 0 && !seen["text"] {
		return errors.New("input_modalities must include text")
	}
	return nil
}

func (g Group) validateUpstreams(upstreams map[string]Upstream) error {
	if len(g.Upstreams) == 0 {
		return nil
	}
	if g.UsesResponsesHTTPCompat() {
		return errors.New("responses_http_compat is supported only with ChatGPT subscriptions")
	}
	if len(g.Subscriptions) > 0 {
		if g.Models == nil || len(g.Models.Only) == 0 {
			return errors.New("mixed groups require a literal models.only list")
		}
		for _, model := range g.Models.Only {
			if model.Literal == "" || model.Regex != "" {
				return errors.New("mixed groups require a literal models.only list")
			}
		}
	}
	seen := map[string]bool{}
	owners := map[string]string{}
	for _, name := range g.Upstreams {
		upstream, ok := upstreams[name]
		if !ok {
			return fmt.Errorf("unknown upstream %q", name)
		}
		if seen[name] {
			return fmt.Errorf("duplicate upstream %q", name)
		}
		seen[name] = true
		for model := range upstream.Models {
			if owner, ok := owners[model]; ok {
				return fmt.Errorf("model %q is owned by both upstreams %q and %q", model, owner, name)
			}
			owners[model] = name
		}
	}
	return nil
}

type keyReferences struct {
	Env  yaml.Node `yaml:"api_key_env"`
	File yaml.Node `yaml:"api_key_file"`
}

// validateSecretReferences distinguishes omitted references from empty YAML values.
func validateSecretReferences(root *yaml.Node) error {
	var refs struct {
		Metrics struct {
			Env  yaml.Node `yaml:"bearer_token_env"`
			File yaml.Node `yaml:"bearer_token_file"`
		} `yaml:"metrics"`
		Monitoring struct {
			Env  yaml.Node `yaml:"admin_token_env"`
			File yaml.Node `yaml:"admin_token_file"`
		} `yaml:"monitoring"`
		Upstreams map[string]keyReferences `yaml:"upstreams"`
		Groups    map[string]struct {
			Services map[string]keyReferences `yaml:"services"`
		} `yaml:"groups"`
	}
	if err := root.Decode(&refs); err != nil {
		return fmt.Errorf("config secret references: %w", err)
	}
	if err := validateReference(refs.Metrics.Env, "bearer_token_env"); err != nil {
		return fmt.Errorf("metrics: %w", err)
	}
	if err := validateReference(refs.Metrics.File, "bearer_token_file"); err != nil {
		return fmt.Errorf("metrics: %w", err)
	}
	if err := validateReference(refs.Monitoring.Env, "admin_token_env"); err != nil {
		return fmt.Errorf("monitoring: %w", err)
	}
	if err := validateReference(refs.Monitoring.File, "admin_token_file"); err != nil {
		return fmt.Errorf("monitoring: %w", err)
	}
	for name, sources := range refs.Upstreams {
		if err := validateReference(sources.Env, "api_key_env"); err != nil {
			return fmt.Errorf("upstream %q: %w", name, err)
		}
		if err := validateReference(sources.File, "api_key_file"); err != nil {
			return fmt.Errorf("upstream %q: %w", name, err)
		}
	}
	for group, entry := range refs.Groups {
		for name, sources := range entry.Services {
			if err := validateReference(sources.Env, "api_key_env"); err != nil {
				return fmt.Errorf("group %q service %q: %w", group, name, err)
			}
			if err := validateReference(sources.File, "api_key_file"); err != nil {
				return fmt.Errorf("group %q service %q: %w", group, name, err)
			}
		}
	}
	return nil
}

func validateReference(node yaml.Node, field string) error {
	if node.Kind == 0 {
		return nil
	}
	if node.Kind == yaml.AliasNode && node.Alias != nil {
		node = *node.Alias
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" || strings.TrimSpace(node.Value) == "" {
		return fmt.Errorf("%s must be a nonempty string", field)
	}
	return nil
}
