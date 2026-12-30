package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const maxPayload = 64 << 20

type modelPolicy interface{ Allows(string) bool }

type modelGrantKey struct{}
type modelPolicyKey struct{}

func WithModelPolicy(r *http.Request, models interface{ Allows(string) bool }) *http.Request {
	if models == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), modelPolicyKey{}, models))
}

type modelIntersection struct {
	group, credential modelPolicy
}

func (p modelIntersection) Allows(id string) bool {
	return p.credential.Allows(id) && (p.group == nil || p.group.Allows(id))
}

func (p modelIntersection) Lists(id string) bool { return listedModel(p.group, id) }

// WithModelGrant binds a key's model allowlist to an already authenticated request.
func WithModelGrant(r *http.Request, models []string) *http.Request {
	if models == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), modelGrantKey{}, models))
}

type websocketAuthorizationKey struct{}

// WithWebSocketAuthorization rechecks admission before forwarding each event.
func WithWebSocketAuthorization(r *http.Request, allowed func(string, string) bool) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), websocketAuthorizationKey{}, allowed))
}

func authorizedFrame(r *http.Request, payload []byte) bool {
	allowed, ok := r.Context().Value(websocketAuthorizationKey{}).(func(string, string) bool)
	if !ok {
		return true
	}
	model, _ := fieldString(payload, "model")
	kind, _ := fieldString(payload, "type")
	return allowed(kind, model)
}

type modelGrant struct {
	group modelPolicy
	key   []string
}

func (g modelGrant) Allows(id string) bool {
	return slices.Contains(g.key, id) && (g.group == nil || g.group.Allows(id))
}

func (g modelGrant) Lists(id string) bool { return g.Allows(id) }

func inspectRequest(r *http.Request, policy modelPolicy, modelID *string, decode bool, inspected ...func([]byte)) int {
	enc := r.Header.Values("Content-Encoding")
	if len(enc) > 1 {
		return http.StatusUnsupportedMediaType
	}
	encoding := ""
	if len(enc) == 1 {
		encoding = strings.ToLower(strings.TrimSpace(enc[0]))
	}
	if encoding != "" && encoding != "identity" && encoding != "gzip" && encoding != "zstd" {
		return http.StatusUnsupportedMediaType
	}
	if r.Body == nil {
		return http.StatusBadRequest
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxPayload+1))
	if err != nil {
		return http.StatusBadRequest
	}
	_ = r.Body.Close()
	if len(raw) > maxPayload {
		return http.StatusRequestEntityTooLarge
	}
	var reader io.Reader = bytes.NewReader(raw)
	switch encoding {
	case "gzip":
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return http.StatusBadRequest
		}
		defer gz.Close()
		reader = gz
	case "zstd":
		z, err := zstd.NewReader(reader, zstd.WithDecoderMaxMemory(maxPayload+1))
		if err != nil {
			return http.StatusBadRequest
		}
		defer z.Close()
		reader = z
	}
	decoded, err := io.ReadAll(io.LimitReader(reader, maxPayload+1))
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return http.StatusRequestEntityTooLarge
	}
	if err != nil {
		return http.StatusBadRequest
	}
	if len(decoded) > maxPayload {
		return http.StatusRequestEntityTooLarge
	}
	model, ok := fieldString(decoded, "model")
	if modelID != nil {
		*modelID = model
	}
	if policy != nil && (!ok || model == "") {
		return http.StatusBadRequest
	}
	if policy != nil && !policy.Allows(model) {
		return http.StatusForbidden
	}
	for _, observe := range inspected {
		observe(decoded)
	}
	if decode {
		raw = decoded
		r.Header.Del("Content-Encoding")
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.ContentLength = int64(len(raw))
	return 0
}

// fieldString rejects duplicate keys, non-objects, trailing JSON and non-string values.
func fieldString(data []byte, field string) (string, bool) {
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return "", false
	}
	found := false
	value := ""
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return "", false
		}
		key, ok := token.(string)
		if !ok {
			return "", false
		}
		var raw json.RawMessage
		if dec.Decode(&raw) != nil {
			return "", false
		}
		if strings.EqualFold(key, field) {
			if key != field || found || json.Unmarshal(raw, &value) != nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return "", false
			}
			found = true
		}
	}
	if _, err := dec.Token(); err != nil {
		return "", false
	}
	var extra json.RawMessage
	if dec.Decode(&extra) != io.EOF {
		return "", false
	}
	return value, found
}
