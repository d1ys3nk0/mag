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

func filterCatalog(resp *http.Response, policy modelPolicy) error {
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
		if policy.Allows(name) {
			kept = append(kept, entry)
		}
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
