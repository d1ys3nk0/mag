package config

import "testing"

func TestModelOperationCapabilities(t *testing.T) {
	legacy := Model{ContextWindow: 4096}
	if !legacy.Supports("/v1/responses") || !legacy.Supports("/v1/chat/completions") || legacy.Supports("/v1/embeddings") {
		t.Fatal("legacy model must support chat only")
	}
	embedding := Model{Type: "embedding", Operations: []string{"embeddings"}}
	if !embedding.Supports("/v1/embeddings") || embedding.Supports("/v1/responses") {
		t.Fatal("embedding operation mismatch")
	}
	if err := embedding.validate(); err != nil {
		t.Fatal(err)
	}
	invalid := Model{Type: "embedding", Operations: []string{"responses"}}
	if invalid.validate() == nil {
		t.Fatal("incompatible operation accepted")
	}
}

func TestUpstreamWireAPIOptional(t *testing.T) {
	u := Upstream{Provider: "openai-compatible", BaseURL: "http://localhost/v1", Unauthenticated: true, Models: map[string]Model{"embed": {Type: "embedding"}}}
	if err := u.validate(); err != nil {
		t.Fatalf("wire_api omitted: %v", err)
	}
	u.WireAPI = "unknown"
	if u.validate() == nil {
		t.Fatal("unsupported wire_api accepted")
	}
}
