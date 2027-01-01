package proxy

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
)

// Endpoint couples one approved model to its destination and credential.
type Endpoint struct {
	Target          *url.URL
	Token           string
	Unauthenticated bool
	Model           config.Model
}

func localHeaders(in http.Header) http.Header {
	out := make(http.Header)
	for _, key := range []string{"Accept", "Content-Type", "Content-Encoding", "User-Agent", "Thread-Id", "Session-Id"} {
		if value := in.Get(key); value != "" {
			out.Set(key, value)
		}
	}
	return out
}

func (h *handler) discover(w http.ResponseWriter, r *http.Request, route Route) {
	entries := make([]json.RawMessage, 0, len(route.Local))
	if route.Select != nil {
		entries = append(entries, h.subscriptionCatalog(r, route)...)
	}
	for _, id := range slices.Sorted(maps.Keys(route.Local)) {
		if route.Models != nil && !route.Models.Allows(id) {
			continue
		}
		model := route.Local[id].Model
		if r.URL.Query().Get("type") != "all" && model.Type != "" && model.Type != "chat" {
			continue
		}
		entries = append(entries, modelInfo(id, model, len(entries)))
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "private, no-store")
	if isCodexRequest(r) {
		_ = json.NewEncoder(w).Encode(map[string]any{"models": entries})
		return
	}
	data := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		if id, ok := fieldString(entry, "slug"); ok {
			data = append(data, map[string]any{"id": id, "object": "model", "owned_by": "mag"})
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

// Discovery must still return local models when ChatGPT is unreachable.
// Never send the caller's authorization or conditional cache headers.
func (h *handler) subscriptionCatalog(r *http.Request, route Route) []json.RawMessage {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	source, auth, generation, status := authorizeRoute(ctx, route, r.Header)
	if status != 0 {
		return nil
	}
	target, status := source.Target(http.MethodGet, route.Path)
	if status != 0 || target == nil {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil
	}
	req.URL.RawQuery = catalogUpstreamQuery(r, target)
	req.Header = auth.Clone()
	req.Header.Set("Accept", "application/json")
	for _, key := range []string{"User-Agent", "Originator"} {
		if value := r.Header.Get(key); value != "" {
			req.Header.Set(key, value)
		}
	}
	resp, err := h.transport.RoundTrip(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		source.Invalidate(generation)
	}
	policy := route.Models
	if policy == nil {
		policy = allowAllModels{}
	}
	if resp.StatusCode != http.StatusOK || filterCatalog(resp, policy, route.DisableResponsesLiteFor) != nil {
		return nil
	}
	var result struct {
		Models []json.RawMessage `json:"models"`
		Data   []json.RawMessage `json:"data"`
	}
	if json.NewDecoder(resp.Body).Decode(&result) != nil {
		return nil
	}
	// A plain OpenAI list has no Codex metadata. Supply a minimal
	// entry without guessing a context window or reasoning levels.
	for _, item := range result.Data {
		if id, ok := fieldString(item, "id"); ok {
			result.Models = append(result.Models, modelInfo(id, config.Model{Tools: true}, len(result.Models)))
		}
	}
	seen := make(map[string]bool)
	kept := result.Models[:0]
	for _, entry := range result.Models {
		id, ok := fieldString(entry, "slug")
		_, local := route.Local[id]
		if ok && !local && !seen[id] {
			kept = append(kept, entry)
			seen[id] = true
		}
	}
	return kept
}

func modelInfo(id string, m config.Model, priority int) json.RawMessage {
	if m.DisplayName == "" {
		m.DisplayName = id
	}
	if len(m.InputModalities) == 0 {
		m.InputModalities = []string{"text"}
	}
	levels := make([]map[string]string, 0, len(m.ReasoningEfforts))
	for _, effort := range m.ReasoningEfforts {
		levels = append(levels, map[string]string{"effort": effort, "description": effort + " reasoning effort"})
	}
	shell := "disabled"
	if m.Tools {
		shell = "unified_exec"
	}
	info := map[string]any{
		"slug": id, "display_name": m.DisplayName,
		"supported_reasoning_levels": levels, "shell_type": shell, "visibility": "list",
		"supported_in_api": true, "priority": priority, "input_modalities": m.InputModalities,
		"base_instructions":            "You are a coding assistant. Follow the user's instructions.",
		"supports_reasoning_summaries": false, "support_verbosity": false,
		"truncation_policy":            map[string]any{"mode": "tokens", "limit": 10000},
		"supports_parallel_tool_calls": false, "experimental_supported_tools": []string{},
	}
	if m.ContextWindow > 0 {
		info["context_window"] = m.ContextWindow
	}
	if m.DefaultReasoningEffort != "" {
		info["default_reasoning_level"] = m.DefaultReasoningEffort
	}
	data, _ := json.Marshal(info)
	return data
}
