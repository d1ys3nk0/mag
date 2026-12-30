package config

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/d1ys3nk0/mag/internal/secret"
)

type Service struct {
	BaseURL         string         `yaml:"base_url" json:"base_url"`
	APIKeyEnv       string         `yaml:"api_key_env,omitempty" json:"api_key_env,omitempty"`
	APIKeyFile      string         `yaml:"api_key_file,omitempty" json:"api_key_file,omitempty"`
	Unauthenticated bool           `yaml:"unauthenticated,omitempty" json:"unauthenticated,omitempty"`
	Adapter         string         `yaml:"adapter,omitempty" json:"adapter,omitempty"`
	Routes          []ServiceRoute `yaml:"routes" json:"routes"`
	MaxBodyBytes    int64          `yaml:"max_body_bytes,omitempty" json:"max_body_bytes,omitempty"`
	TimeoutSeconds  int            `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
}

type ServiceRoute struct {
	Method    string   `yaml:"method" json:"method"`
	Path      string   `yaml:"path" json:"path"`
	Operation string   `yaml:"operation,omitempty" json:"operation,omitempty"`
	Query     []string `yaml:"query,omitempty" json:"query,omitempty"`
}

func (s Service) Validate() error {
	if err := validBaseURL(s.BaseURL); err != nil {
		return err
	}
	base, _ := url.Parse(s.BaseURL)
	basePath := strings.TrimSuffix(base.Path, "/")
	if base.RawPath != "" || strings.HasSuffix(base.Path, "//") || basePath != "" && !ValidServicePath(basePath) {
		return fmt.Errorf("base_url must use a canonical path")
	}
	if err := secret.Validate(s.APIKeyEnv, s.APIKeyFile); err != nil {
		return err
	}
	if (s.APIKeyEnv != "" || s.APIKeyFile != "") == s.Unauthenticated {
		return fmt.Errorf("choose exactly one of api_key_env, api_key_file, or unauthenticated: true")
	}
	switch s.Adapter {
	case "", "gliner", "mineru", "pyannote", "video":
	default:
		return fmt.Errorf("unsupported adapter %q", s.Adapter)
	}
	if len(s.Routes) == 0 {
		return fmt.Errorf("routes must not be empty")
	}
	if s.MaxBodyBytes < 0 || s.MaxBodyBytes > 1<<30 || s.TimeoutSeconds < 0 || s.TimeoutSeconds > 3600 {
		return fmt.Errorf("max_body_bytes or timeout_seconds is out of range")
	}
	seen := map[string]bool{}
	for _, route := range s.Routes {
		switch route.Method {
		case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
		default:
			return fmt.Errorf("unsupported method %q", route.Method)
		}
		if route.Operation != "" && !groupName.MatchString(route.Operation) {
			return fmt.Errorf("invalid operation name %q", route.Operation)
		}
		key := route.Method + " " + route.Path
		if seen[key] {
			return fmt.Errorf("duplicate route %q", key)
		}
		seen[key] = true
		if s.Adapter == "" {
			if !ValidServicePath(route.Path) {
				return fmt.Errorf("generic route %q must be an exact canonical path", key)
			}
			targetPath := strings.TrimRight(basePath+route.Path, "/") + "/"
			for _, prefix := range []string{"/v1/tasks/", "/v1/files/", "/v1/jobs/", "/v1/videos/"} {
				if strings.Contains(targetPath, prefix) {
					return fmt.Errorf("native asynchronous route %q requires an adapter", key)
				}
			}
		} else if ServiceOperation(s.Adapter, route.Method, route.Path) == "" {
			return fmt.Errorf("route %q is unsupported by adapter %q", key, s.Adapter)
		}
		seenQuery := map[string]bool{}
		for _, name := range route.Query {
			if !subscriptionName.MatchString(name) || seenQuery[name] {
				return fmt.Errorf("invalid or duplicate query field %q", name)
			}
			if s.Adapter != "" && !(s.Adapter == "pyannote" && key == "POST /v1/jobs" && name == "num_speakers") {
				return fmt.Errorf("query field %q is unsupported for %s", name, key)
			}
			switch strings.ToLower(name) {
			case "key", "api_key", "apikey", "authorization", "access_token", "token":
				return fmt.Errorf("query field %q is reserved for authentication", name)
			}
			seenQuery[name] = true
		}
	}
	return nil
}

// ValidServicePath accepts only canonical, unescaped HTTP path segments.
func ValidServicePath(path string) bool {
	if path == "/" {
		return true
	}
	if !strings.HasPrefix(path, "/") {
		return false
	}
	for _, segment := range strings.Split(path[1:], "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
		for _, c := range segment {
			if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("-_.", c)) {
				return false
			}
		}
	}
	return true
}

// ServiceOperation classifies each adapter route before configuration can expose it.
func ServiceOperation(adapter, method, path string) string {
	switch adapter {
	case "gliner":
		switch method + " " + path {
		case "GET /health", "GET /openapi.json":
			return "discovery"
		case "POST /v1/entities", "POST /v1/relations", "POST /v1/classify", "POST /v1/structures":
			return strings.TrimPrefix(path, "/v1/")
		}
	case "mineru":
		switch method + " " + path {
		case "GET /health", "GET /v1/health", "GET /v1/models", "GET /v1/tiers", "GET /openapi.json":
			return "discovery"
		case "POST /v1/tasks":
			return "submit"
		case "GET /v1/tasks/{id}":
			return "poll"
		case "PUT /v1/tasks/{id}/uploads/{file}":
			return "upload"
		case "POST /v1/tasks/{id}/cancel":
			return "cancel"
		case "GET /v1/files/{file}":
			return "file-metadata"
		case "GET /v1/files/{file}/content", "HEAD /v1/files/{file}/content":
			return "download"
		}
	case "pyannote":
		switch method + " " + path {
		case "GET /health", "GET /openapi.json":
			return "discovery"
		case "POST /v1/jobs":
			return "submit"
		case "GET /v1/jobs/{id}":
			return "poll"
		case "DELETE /v1/jobs/{id}":
			return "cancel"
		}
	case "video":
		switch method + " " + path {
		case "POST /v1/videos":
			return "submit"
		case "GET /v1/videos/{id}":
			return "poll"
		case "GET /v1/videos/{id}/content", "HEAD /v1/videos/{id}/content":
			return "download"
		}
	}
	return ""
}
