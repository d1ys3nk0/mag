// Package config loads and validates the server configuration.
package config

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"time"

	"github.com/d1ys3nk0/mag/internal/policy"
	"github.com/d1ys3nk0/mag/internal/secret"
	"go.yaml.in/yaml/v3"
)

type Config struct {
	Usage         UsageConfig             `yaml:"usage" json:"usage"`
	Monitoring    *Monitoring             `yaml:"monitoring" json:"monitoring,omitempty"`
	Metrics       Metrics                 `yaml:"metrics" json:"metrics"`
	Server        Server                  `yaml:"server" json:"server"`
	Subscriptions map[string]Subscription `yaml:"subscriptions" json:"subscriptions"`
	Upstreams     map[string]Upstream     `yaml:"upstreams" json:"upstreams,omitempty"`
	Groups        map[string]Group        `yaml:"groups" json:"groups"`
}

const DefaultShutdownTimeout = 15 * time.Minute

type Server struct {
	Host            string        `yaml:"host" json:"host"`
	Port            int           `yaml:"port" json:"port"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout" json:"shutdown_timeout"`
}
type Metrics struct {
	Listen          string `yaml:"listen" json:"listen"`
	BearerTokenEnv  string `yaml:"bearer_token_env" json:"bearer_token_env,omitempty"`
	BearerTokenFile string `yaml:"bearer_token_file" json:"bearer_token_file,omitempty"`
}

type Monitoring struct {
	AdminTokenEnv  string `yaml:"admin_token_env" json:"admin_token_env,omitempty"`
	AdminTokenFile string `yaml:"admin_token_file" json:"admin_token_file,omitempty"`
	RetentionDays  int    `yaml:"retention_days" json:"retention_days"`
}

type Subscription struct {
	Provider string `yaml:"provider" json:"provider"`
}
type Group struct {
	Services                map[string]Service  `yaml:"services,omitempty" json:"services,omitempty"`
	Quota                   Quota               `yaml:"quota" json:"quota,omitempty"`
	DisableResponsesLiteFor []string            `yaml:"disable_responses_lite_for,omitempty" json:"disable_responses_lite_for,omitempty"`
	ResponsesHTTPCompat     *bool               `yaml:"responses_http_compat,omitempty" json:"responses_http_compat,omitempty"`
	Subscriptions           []string            `yaml:"subscriptions" json:"subscriptions"`
	Upstreams               []string            `yaml:"upstreams" json:"upstreams,omitempty"`
	Strategy                string              `yaml:"strategy" json:"strategy"`
	Models                  *policy.ModelPolicy `yaml:"models" json:"models,omitempty"`
}

func (g Group) UsesResponsesHTTPCompat() bool {
	return g.ResponsesHTTPCompat != nil && *g.ResponsesHTTPCompat
}

var subscriptionName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
var groupName = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$`)

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parse(data)
}

// LoadEnvironment reads configuration from the selected environment source.
// When allowMissingDefault is true, an absent implicit default returns nil.
func LoadEnvironment(allowMissingDefault bool) (*Config, error) {
	path, pathSet := os.LookupEnv("MAG_CONFIG_PATH")
	if encoded := os.Getenv("MAG_CONFIG_BSF"); encoded != "" {
		if pathSet {
			return nil, errors.New("set only one of MAG_CONFIG_PATH and MAG_CONFIG_BSF")
		}
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("MAG_CONFIG_BSF must contain standard Base64: %w", err)
		}
		return parse(data)
	}
	if pathSet && path == "" {
		return nil, errors.New("MAG_CONFIG_PATH must contain a file path")
	}
	if !pathSet {
		path = "/config.yml"
	}
	cfg, err := Load(path)
	if allowMissingDefault && !pathSet && errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return cfg, err
}

func parse(data []byte) (*Config, error) {
	c := &Config{Usage: DefaultUsageConfig(), Server: Server{Host: "127.0.0.1", Port: 8080, ShutdownTimeout: DefaultShutdownTimeout}}
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if len(root.Content) > 0 {
		top := root.Content[0]
		if top.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(top.Content); i += 2 {
				if top.Content[i].Value == "server" && top.Content[i+1].Kind == yaml.MappingNode {
					server := top.Content[i+1]
					for j := 0; j+1 < len(server.Content); j += 2 {
						if server.Content[j].Value == "auth" {
							return nil, fmt.Errorf("server.auth was removed; remove it from the configuration and issue scoped keys with mag keys create")
						}
					}
				}
				if top.Content[i].Value != "groups" {
					continue
				}
				groups := top.Content[i+1]
				if groups.Kind != yaml.MappingNode {
					continue
				}
				for j := 0; j+1 < len(groups.Content); j += 2 {
					group := groups.Content[j+1]
					if group.Kind != yaml.MappingNode {
						continue
					}
					for k := 0; k+1 < len(group.Content); k += 2 {
						if group.Content[k].Value == "models" {
							if group.Content[k+1].Tag == "!!null" {
								return nil, fmt.Errorf("group %q: models must be a mapping", groups.Content[j].Value)
							}
							var p policy.ModelPolicy
							if err := group.Content[k+1].Decode(&p); err != nil {
								return nil, fmt.Errorf("group %q: %w", groups.Content[j].Value, err)
							}
						}
					}
				}
			}
		}
	}
	if err := validateSecretReferences(&root); err != nil {
		return nil, err
	}
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("config: multiple YAML documents")
		}
		return nil, fmt.Errorf("config: %w", err)
	}
	if _, err := c.Usage.Location(); err != nil {
		return nil, err
	}
	if c.Server.Host == "" || c.Server.Port < 1 || c.Server.Port > 65535 {
		return nil, fmt.Errorf("server requires a host and valid port")
	}
	if c.Server.ShutdownTimeout <= 0 {
		return nil, fmt.Errorf("server.shutdown_timeout must be positive")
	}
	if err := secret.Validate(c.Metrics.BearerTokenEnv, c.Metrics.BearerTokenFile); err != nil {
		return nil, fmt.Errorf("metrics bearer token: %w", err)
	}
	if m := c.Monitoring; m != nil {
		if c.Metrics.Listen == "" {
			return nil, fmt.Errorf("monitoring requires metrics.listen")
		}
		if err := secret.Validate(m.AdminTokenEnv, m.AdminTokenFile); err != nil {
			return nil, fmt.Errorf("monitoring admin token: %w", err)
		}
		if m.AdminTokenEnv == "" && m.AdminTokenFile == "" {
			return nil, fmt.Errorf("monitoring requires an admin token source")
		}
		if m.RetentionDays < 0 || m.RetentionDays > 36500 {
			return nil, fmt.Errorf("monitoring.retention_days must be between 0 and 36500")
		}
	}
	if len(c.Groups) == 0 {
		return nil, fmt.Errorf("groups must not be empty")
	}
	for name, sub := range c.Subscriptions {
		if !subscriptionName.MatchString(name) {
			return nil, fmt.Errorf("invalid subscription name %q", name)
		}
		if sub.Provider != "chatgpt" {
			return nil, fmt.Errorf("subscription %q: unsupported provider %q", name, sub.Provider)
		}
	}
	for name, upstream := range c.Upstreams {
		if !subscriptionName.MatchString(name) {
			return nil, fmt.Errorf("invalid upstream name %q", name)
		}
		if _, exists := c.Subscriptions[name]; exists {
			return nil, fmt.Errorf("upstream %q conflicts with a subscription of the same name", name)
		}
		if err := upstream.validate(); err != nil {
			return nil, fmt.Errorf("upstream %q: %w", name, err)
		}
	}
	for name, group := range c.Groups {
		if !groupName.MatchString(name) {
			return nil, fmt.Errorf("invalid group name %q", name)
		}
		if err := group.Quota.validate(); err != nil {
			return nil, fmt.Errorf("group %q: %w", name, err)
		}
		hasModels := len(group.Subscriptions) > 0 || len(group.Upstreams) > 0
		if group.Strategy != "round-robin" && (hasModels || group.Strategy != "") {
			return nil, fmt.Errorf("group %q: strategy must be round-robin", name)
		}
		if !hasModels && len(group.Services) == 0 {
			return nil, fmt.Errorf("group %q: at least one subscription, upstream or service is required", name)
		}
		for serviceName, service := range group.Services {
			if serviceName == "v1" || !groupName.MatchString(serviceName) {
				return nil, fmt.Errorf("group %q: invalid service name %q", name, serviceName)
			}
			if err := service.Validate(); err != nil {
				return nil, fmt.Errorf("group %q service %q: %w", name, serviceName, err)
			}
		}
		seen := map[string]bool{}
		provider := ""
		for i, subName := range group.Subscriptions {
			sub, ok := c.Subscriptions[subName]
			if !ok {
				return nil, fmt.Errorf("group %q subscription[%d]: unknown subscription %q", name, i, subName)
			}
			if seen[subName] {
				return nil, fmt.Errorf("group %q subscription[%d]: duplicate subscription %q", name, i, subName)
			}
			seen[subName] = true
			if provider != "" && provider != sub.Provider {
				return nil, fmt.Errorf("group %q: providers must match", name)
			}
			provider = sub.Provider
		}
		if err := group.validateUpstreams(c.Upstreams); err != nil {
			return nil, fmt.Errorf("group %q: %w", name, err)
		}
	}
	return c, nil
}
