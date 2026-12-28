// Package contextusage estimates selected request components without retaining their contents.
package contextusage

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	"github.com/tiktoken-go/tokenizer"
)

// Context contains approximate o200k_base token counts, excluding protocol framing.
// MCP is a subset of Tools, not an additional component.
type Context struct {
	Base           *int64 `json:"base_tokens"`
	Developer      *int64 `json:"developer_tokens"`
	Tools          *int64 `json:"tool_tokens"`
	MCP            *int64 `json:"mcp_tokens"`
	Partial        bool   `json:"partial"`
	Start          string `json:"start"`
	ambiguous      bool
	toolsDigest    [32]byte
	hasToolsDigest bool
}

// Analyze reads a Responses HTTP body or response.create WebSocket frame. It never
// stores the payload. Estimates use the locally bundled o200k_base vocabulary;
// actual model accounting and serialized tool overhead can differ.
func Analyze(payload []byte) *Context {
	var req map[string]json.RawMessage
	if json.Unmarshal(payload, &req) != nil || req == nil {
		return nil
	}
	enc, err := tokenizer.Get(tokenizer.O200kBase)
	if err != nil {
		return nil
	}
	c := &Context{Partial: true, Start: "uncertain"}
	additionalTools := false
	var liteTools json.RawMessage
	toolsOverlap := false
	mcpIncomplete := false
	unknownDeveloper := false
	baseOverlap := false
	topInstructions := false
	if v, ok := req["previous_response_id"]; ok && string(v) != "null" {
		c.Start = "continuation"
	}
	count := func(s string) *int64 {
		n, err := enc.Count(s)
		if err != nil {
			return nil
		}
		x := int64(n)
		return &x
	}
	add := func(dst **int64, v *int64) {
		if v == nil {
			c.ambiguous = true
			return
		}
		if *dst == nil {
			x := *v
			*dst = &x
		} else {
			**dst += *v
		}
	}
	if raw, ok := req["instructions"]; ok {
		topInstructions = true
		var s string
		if json.Unmarshal(raw, &s) == nil {
			add(&c.Base, count(s))
		} else {
			c.ambiguous = true
		}
	}
	var items []json.RawMessage
	if raw, ok := req["input"]; ok && json.Unmarshal(raw, &items) == nil {
		for _, rawItem := range items {
			var item struct {
				Tools   json.RawMessage `json:"tools"`
				Type    string          `json:"type"`
				Role    string          `json:"role"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
				Metadata struct {
					Kinds []string `json:"content_item_kinds"`
				} `json:"internal_chat_message_metadata_passthrough"`
			}
			if json.Unmarshal(rawItem, &item) != nil {
				c.ambiguous = true
				continue
			}
			if item.Role != "developer" && item.Role != "system" {
				continue
			}
			if item.Type == "additional_tools" {
				if additionalTools {
					toolsOverlap = true
				}
				additionalTools = true
				liteTools = item.Tools
				continue
			}
			if len(item.Content) == 0 {
				c.ambiguous = true
				continue
			}
			for i, part := range item.Content {
				if part.Type != "input_text" {
					c.ambiguous = true
					continue
				}
				kind := ""
				if len(item.Metadata.Kinds) == len(item.Content) {
					kind = item.Metadata.Kinds[i]
				}
				switch {
				case item.Role == "system" || kind == "model.base_instructions":
					if topInstructions {
						baseOverlap = true
						c.Base = nil
						c.ambiguous = true
					} else {
						add(&c.Base, count(part.Text))
					}
				case kind == "generic.developer_instructions":
					add(&c.Developer, count(part.Text))
				default:
					unknownDeveloper = true
					c.ambiguous = true
				}
			}
		}
	} else {
		c.ambiguous = true
	}
	raw, ok := req["tools"]
	if additionalTools {
		if ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			toolsOverlap = true
		}
		raw = liteTools
		ok = len(raw) > 0
	}
	if ok && !toolsOverlap {
		var list []json.RawMessage
		if json.Unmarshal(raw, &list) == nil && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			var total, mcp int64
			valid := true
			foundMCP := false
			for _, tool := range list {
				var compact bytes.Buffer
				if json.Compact(&compact, tool) != nil {
					valid = false
					break
				}
				n := count(compact.String())
				if n == nil {
					valid = false
					break
				}
				total += *n
				var declaration struct {
					Type string `json:"type"`
				}
				if json.Unmarshal(tool, &declaration) == nil && declaration.Type == "mcp" {
					foundMCP = true
					mcp += *n
				} else {
					mcpIncomplete = true
				}
			}
			if valid {
				c.Tools = &total
				if foundMCP || len(list) == 0 {
					c.MCP = &mcp
				}
				var compact bytes.Buffer
				if json.Compact(&compact, raw) == nil {
					c.toolsDigest = sha256.Sum256(compact.Bytes())
					c.hasToolsDigest = true
				}
			}
		}
	}
	if unknownDeveloper || baseOverlap {
		c.Base = nil
	}
	if unknownDeveloper {
		c.Developer = nil
	}
	if toolsOverlap {
		c.ambiguous = true
	}
	c.Partial = mcpIncomplete || c.ambiguous || c.Base == nil || c.Developer == nil || c.Tools == nil || c.MCP == nil
	return c
}

// Inherit combines a request with its explicitly identified warmup. If both
// contain a component, equality of counts cannot establish equality of content.
func Inherit(current, warmup *Context) *Context {
	if current == nil {
		return nil
	}
	out := *current
	if warmup == nil {
		return &out
	}
	merge := func(dst **int64, prev *int64) {
		if *dst == nil && !current.ambiguous && prev != nil {
			v := *prev
			*dst = &v
		} else if *dst != nil && prev != nil {
			*dst = nil
			out.Partial = true
		}
	}
	merge(&out.Base, warmup.Base)
	merge(&out.Developer, warmup.Developer)
	if !(current.hasToolsDigest && warmup.hasToolsDigest && current.toolsDigest == warmup.toolsDigest) {
		merge(&out.Tools, warmup.Tools)
		merge(&out.MCP, warmup.MCP)
	}
	out.Partial = true
	return &out
}
