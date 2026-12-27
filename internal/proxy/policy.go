package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const maxPayload = 64 << 20

type modelPolicy interface{ Allows(string) bool }

func inspectRequest(r *http.Request, policy modelPolicy, observed *turn, decode bool) int {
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
	if policy != nil && (!ok || model == "") {
		return http.StatusBadRequest
	}
	if policy != nil && !policy.Allows(model) {
		return http.StatusForbidden
	}
	if observed != nil {
		observed.model = model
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
		if key == field {
			if found || json.Unmarshal(raw, &value) != nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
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
