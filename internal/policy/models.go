// Package policy defines model selection rules.
package policy

import (
	"encoding/json"
	"fmt"
	"regexp"

	"go.yaml.in/yaml/v3"
)

type ModelPattern struct {
	Literal  string `json:"-"`
	Regex    string `json:"-"`
	compiled *regexp.Regexp
}

func (p ModelPattern) MarshalJSON() ([]byte, error) {
	if p.Regex != "" {
		return json.Marshal(struct {
			Regex string `json:"regex"`
		}{p.Regex})
	}
	return json.Marshal(p.Literal)
}

type ModelPolicy struct {
	Only []ModelPattern `json:"only,omitempty"`
	Deny []ModelPattern `json:"deny,omitempty"`
}

func (p *ModelPolicy) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("models must be a mapping")
	}
	seen := map[string]bool{}
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i].Value, node.Content[i+1]
		if seen[key] {
			return fmt.Errorf("duplicate models key %q", key)
		}
		seen[key] = true
		if key != "only" && key != "deny" {
			return fmt.Errorf("unknown models key %q", key)
		}
		if value.Kind != yaml.SequenceNode || len(value.Content) == 0 {
			return fmt.Errorf("models.%s must be a nonempty list", key)
		}
		entries := make([]ModelPattern, 0, len(value.Content))
		unique := map[string]bool{}
		for index, n := range value.Content {
			var pat ModelPattern
			if n.Kind == yaml.ScalarNode && n.Tag == "!!str" {
				pat.Literal = n.Value
				if pat.Literal == "" {
					return fmt.Errorf("models.%s[%d]: empty literal", key, index)
				}
			} else if n.Kind == yaml.MappingNode && len(n.Content) == 2 && n.Content[0].Value == "regex" && n.Content[1].Tag == "!!str" {
				pat.Regex = n.Content[1].Value
				if pat.Regex == "" {
					return fmt.Errorf("models.%s[%d]: empty regex", key, index)
				}
				re, err := regexp.Compile("\\A(?:" + pat.Regex + ")\\z")
				if err != nil {
					return fmt.Errorf("models.%s[%d]: invalid regex: %w", key, index, err)
				}
				if re.MatchString("") && pat.Regex != ".*" && pat.Regex != "^.*$" && pat.Regex != "(?s:.*)" {
					return fmt.Errorf("models.%s[%d]: regex matches empty string", key, index)
				}
				pat.compiled = re
			} else {
				return fmt.Errorf("models.%s[%d]: expected literal or regex mapping", key, index)
			}
			id := "literal:" + pat.Literal
			if pat.Regex != "" {
				id = "regex:" + pat.Regex
			}
			if unique[id] {
				return fmt.Errorf("models.%s[%d]: duplicate entry", key, index)
			}
			unique[id] = true
			entries = append(entries, pat)
		}
		if key == "only" {
			p.Only = entries
		} else {
			p.Deny = entries
		}
	}
	if len(seen) != 1 {
		return fmt.Errorf("models must specify exactly one of only or deny")
	}
	return nil
}

func (p *ModelPolicy) Allows(model string) bool {
	if p == nil {
		return true
	}
	entries := p.Only
	allow := true
	if len(entries) == 0 {
		entries = p.Deny
		allow = false
	}
	for _, entry := range entries {
		if (entry.Regex != "" && entry.compiled != nil && entry.compiled.MatchString(model)) || (entry.Regex == "" && entry.Literal == model) {
			return allow
		}
	}
	return !allow
}

// Lists reports whether the ID was explicitly allowlisted as a literal.
// Arbitrary IDs accepted by regex and deny rules are not safe metric labels.
func (p *ModelPolicy) Lists(id string) bool {
	if p != nil && id != "" {
		for _, entry := range p.Only {
			if entry.Literal == id {
				return true
			}
		}
	}
	return false
}
