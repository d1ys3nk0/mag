package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/klauspost/compress/zstd"
)

func filterCatalog(resp *http.Response, policy modelPolicy, disableLiteFor []string) error {
	defer resp.Body.Close()
	var reader io.Reader = io.LimitReader(resp.Body, maxPayload+1)
	switch strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding"))) {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return err
		}
		defer gz.Close()
		reader = gz
	case "zstd":
		z, err := zstd.NewReader(reader, zstd.WithDecoderMaxMemory(maxPayload+1))
		if err != nil {
			return err
		}
		defer z.Close()
		reader = z
	default:
		return errors.New("unsupported catalog encoding")
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxPayload+1))
	if err != nil || len(data) > maxPayload {
		return errors.New("invalid catalog")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return errors.New("invalid catalog")
	}
	fields := map[string]json.RawMessage{}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("invalid catalog key")
		}
		if _, exists := fields[key]; exists {
			return errors.New("duplicate catalog key")
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		fields[key] = raw
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	var extra json.RawMessage
	if dec.Decode(&extra) != io.EOF {
		return errors.New("invalid catalog suffix")
	}
	key, id := "models", "slug"
	_, models := fields["models"]
	_, openai := fields["data"]
	if models == openai {
		return errors.New("invalid catalog shape")
	}
	if openai {
		key, id = "data", "id"
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(fields[key], &entries); err != nil || entries == nil {
		return errors.New("invalid catalog entries")
	}
	kept := make([]json.RawMessage, 0, len(entries))
	for _, entry := range entries {
		name, ok := fieldString(entry, id)
		if !ok || name == "" {
			return errors.New("invalid catalog model")
		}
		if !policy.Allows(name) {
			continue
		}
		if models && slices.Contains(disableLiteFor, name) {
			var metadata map[string]json.RawMessage
			if err := json.Unmarshal(entry, &metadata); err != nil {
				return err
			}
			metadata["use_responses_lite"] = json.RawMessage("false")
			entry, err = json.Marshal(metadata)
			if err != nil {
				return err
			}
		}
		kept = append(kept, entry)
	}
	fields[key], err = json.Marshal(kept)
	if err != nil {
		return err
	}
	data, err = json.Marshal(fields)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	resp.Header.Del("ETag")
	resp.Header.Del("Content-Md5")
	resp.Header.Del("Digest")
	return nil
}

type allowAllModels struct{}

func (allowAllModels) Allows(string) bool { return true }

// Codex requires a client version even when MAG serves an OpenAI catalog.
func catalogUpstreamQuery(r *http.Request, target *url.URL) string {
	query := r.URL.Query()
	query.Del("type")
	if target.Path == "/backend-api/codex/models" && query.Get("client_version") == "" {
		query.Set("client_version", "0.179.0")
	}
	return query.Encode()
}

// isCodexRequest recognizes the remote catalog query used by Codex and its originator header.
func isCodexRequest(r *http.Request) bool {
	_, version := r.URL.Query()["client_version"]
	return version || codexOriginator(r.Header.Get("Originator"))
}

// formatCatalog filters the upstream catalog and adapts its shape for the caller.
func formatCatalog(resp *http.Response, r *http.Request, route Route) error {
	policy := route.Models
	if policy == nil {
		policy = allowAllModels{}
	}
	if err := filterCatalog(resp, policy, route.DisableResponsesLiteFor); err != nil {
		return err
	}
	var result struct {
		Models []json.RawMessage `json:"models"`
		Data   []json.RawMessage `json:"data"`
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return err
	}
	if (isCodexRequest(r) && result.Models != nil) || (!isCodexRequest(r) && result.Data != nil) {
		resp.Body = io.NopCloser(bytes.NewReader(data))
		resp.ContentLength = int64(len(data))
		return nil
	}
	var output any
	if isCodexRequest(r) {
		entries := result.Models
		if entries == nil {
			entries = make([]json.RawMessage, 0, len(result.Data))
			for _, item := range result.Data {
				id, _ := fieldString(item, "id")
				entries = append(entries, modelInfo(id, config.Model{Tools: true}, len(entries)))
			}
		}
		output = map[string]any{"models": entries}
	} else {
		entries := result.Data
		if entries == nil {
			entries = make([]json.RawMessage, 0, len(result.Models))
			for _, item := range result.Models {
				id, _ := fieldString(item, "slug")
				encoded, _ := json.Marshal(map[string]any{"id": id, "object": "model", "owned_by": "mag"})
				entries = append(entries, encoded)
			}
		}
		output = map[string]any{"object": "list", "data": entries}
	}
	data, err = json.Marshal(output)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.Header.Del("Content-Length")
	return nil
}
