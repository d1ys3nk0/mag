package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

var compatAllowed = map[string]bool{"model": true, "input": true, "instructions": true, "stream": true, "store": true, "include": true, "tools": true, "tool_choice": true, "reasoning": true, "previous_response_id": true, "truncation": true}

func normalizeLiteLLM(r *http.Request) (bool, int) {
	if enc := strings.TrimSpace(r.Header.Get("Content-Encoding")); enc != "" && enc != "identity" {
		return false, http.StatusUnsupportedMediaType
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxPayload+1))
	_ = r.Body.Close()
	if err != nil || len(raw) > maxPayload {
		return false, http.StatusBadRequest
	}
	var input map[string]json.RawMessage
	if json.Unmarshal(raw, &input) != nil || input == nil {
		return false, http.StatusBadRequest
	}
	out := map[string]json.RawMessage{}
	for k, v := range input {
		if compatAllowed[k] {
			out[k] = v
		}
	}
	stream := false
	if v, ok := out["stream"]; ok && string(v) != "null" {
		if json.Unmarshal(v, &stream) != nil {
			return false, http.StatusBadRequest
		}
	}
	var text string
	if v, ok := out["input"]; ok && json.Unmarshal(v, &text) == nil && !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
		out["input"], _ = json.Marshal([]any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "input_text", "text": text}}}})
	}
	var instructions string
	if v, ok := out["instructions"]; !ok || json.Unmarshal(v, &instructions) != nil || instructions == "" {
		out["instructions"] = json.RawMessage(`" "`)
	}
	out["stream"] = json.RawMessage("true")
	out["store"] = json.RawMessage("false")
	var include []json.RawMessage
	if v, ok := out["include"]; ok && string(v) != "null" {
		if json.Unmarshal(v, &include) != nil {
			return false, http.StatusBadRequest
		}
	}
	found := false
	for _, v := range include {
		var s string
		if json.Unmarshal(v, &s) == nil && s == "reasoning.encrypted_content" {
			found = true
		}
	}
	if !found {
		include = append(include, json.RawMessage(`"reasoning.encrypted_content"`))
	}
	out["include"], _ = json.Marshal(include)
	var tier string
	if json.Unmarshal(input["service_tier"], &tier) == nil {
		if tier == "fast" {
			tier = "priority"
		}
		if tier == "priority" || tier == "default" {
			out["service_tier"], _ = json.Marshal(tier)
		}
	}
	body, err := json.Marshal(out)
	if err != nil {
		return false, http.StatusBadRequest
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Del("Content-Encoding")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "text/event-stream")
	return stream, 0
}

func compatFailure(resp *http.Response, secrets []string) {
	retry := resp.Header.Get("Retry-After")
	resp.Header = make(http.Header)
	_ = resp.Body.Close()
	data := []byte(`{"error":{"message":"Upstream request failed","type":"adapter_error"}}`)
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	resp.Header.Set("Content-Type", "application/json")
	if retry != "" {
		valid := false
		if _, err := strconv.ParseUint(retry, 10, 64); err == nil {
			valid = true
		}
		if _, err := http.ParseTime(retry); err == nil {
			valid = true
		}
		for _, secret := range secrets {
			if secret != "" && strings.Contains(retry, secret) {
				valid = false
			}
		}
		if valid {
			resp.Header.Set("Retry-After", retry)
		}
	}
}

type bufferedResponseBody struct {
	io.Reader
	io.Closer
}

func prepareCompatStream(resp *http.Response) error {
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	if resp.Header.Get("Content-Encoding") != "" && !strings.EqualFold(resp.Header.Get("Content-Encoding"), "identity") {
		return errors.New("encoded upstream stream")
	}
	if resp.Header.Get("Content-Type") != "" {
		return nil
	}
	reader := bufio.NewReader(resp.Body)
	var prefix bytes.Buffer
	read := func() (byte, error) {
		if prefix.Len() == 4096 {
			return 0, errors.New("stream prelude too long")
		}
		b, err := reader.ReadByte()
		if err == nil {
			_ = prefix.WriteByte(b)
		}
		return b, err
	}
	valid := false
	for !valid {
		b, err := read()
		if err != nil {
			return errors.New("upstream did not return an event stream")
		}
		switch b {
		case '\n':
			continue
		case '\r':
			if b, err = read(); err != nil || b != '\n' {
				return errors.New("upstream did not return an event stream")
			}
		case ':':
			for b != '\n' {
				if b, err = read(); err != nil {
					return errors.New("upstream did not return an event stream")
				}
			}
		case 'd', 'e':
			expected := "ata:"
			if b == 'e' {
				expected = "vent:"
			}
			for i := range len(expected) {
				if b, err = read(); err != nil || b != expected[i] {
					return errors.New("upstream did not return an event stream")
				}
			}
			valid = true
		default:
			return errors.New("upstream did not return an event stream")
		}
	}
	resp.Body = &bufferedResponseBody{Reader: io.MultiReader(bytes.NewReader(prefix.Bytes()), reader), Closer: resp.Body}
	resp.Header.Set("Content-Type", "text/event-stream")
	return nil
}

func compatResponse(resp *http.Response, stream bool, secrets []string) error {
	if resp.StatusCode != http.StatusOK {
		compatFailure(resp, secrets)
		return nil
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "text/event-stream" {
		return errors.New("upstream did not return an event stream")
	}
	resp.Header = make(http.Header)
	resp.ContentLength = -1
	if stream {
		resp.Body = &compatStream{source: resp.Body, reader: bufio.NewReader(resp.Body), secrets: secrets}
		resp.Header.Set("Content-Type", "text/event-stream")
		resp.Header.Set("Cache-Control", "no-cache")
		return nil
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), maxPayload)
	items := map[int]json.RawMessage{}
	text := map[int]json.RawMessage{}
	var data []string
	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if strings.HasPrefix(line, "data:") {
			data = append(data, strings.TrimLeft(line[5:], " "))
			continue
		}
		if line != "" || len(data) == 0 {
			continue
		}
		payload := strings.Join(data, "\n")
		data = nil
		var event struct {
			Type     string          `json:"type"`
			Index    *int            `json:"output_index"`
			Item     json.RawMessage `json:"item"`
			Text     string          `json:"text"`
			Response json.RawMessage `json:"response"`
		}
		if json.Unmarshal([]byte(payload), &event) != nil {
			continue
		}
		switch event.Type {
		case "response.output_item.done":
			if event.Index != nil && len(event.Item) > 0 {
				items[*event.Index] = event.Item
			}
		case "response.output_text.done":
			if event.Index != nil {
				text[*event.Index], _ = json.Marshal(map[string]any{"type": "message", "role": "assistant", "status": "completed", "content": []any{map[string]any{"type": "output_text", "text": event.Text, "annotations": []any{}}}})
			}
		case "response.failed", "error":
			return errors.New("upstream request failed")
		case "response.completed", "response.incomplete":
			var result map[string]json.RawMessage
			if json.Unmarshal(event.Response, &result) != nil || result == nil {
				return errors.New("invalid terminal response")
			}
			var output []json.RawMessage
			if json.Unmarshal(result["output"], &output) != nil || len(output) == 0 {
				for k, v := range items {
					text[k] = v
				}
				keys := make([]int, 0, len(text))
				for k := range text {
					keys = append(keys, k)
				}
				sort.Ints(keys)
				output = make([]json.RawMessage, 0, len(keys))
				for _, k := range keys {
					output = append(output, text[k])
				}
				result["output"], _ = json.Marshal(output)
			}
			body, err := json.Marshal(result)
			if err != nil {
				return err
			}
			resp.Body = io.NopCloser(bytes.NewReader(body))
			resp.ContentLength = int64(len(body))
			resp.Header.Set("Content-Type", "application/json")
			return nil
		}
	}
	return errors.New("upstream stream ended without a completed response")
}

type compatStream struct {
	source  io.ReadCloser
	reader  *bufio.Reader
	pending []byte
	secrets []string
}

func (s *compatStream) Close() error { return s.source.Close() }
func (s *compatStream) Read(p []byte) (int, error) {
	if len(s.pending) == 0 {
		var frame bytes.Buffer
		for {
			line, err := s.reader.ReadSlice('\n')
			if frame.Len()+len(line) > maxPayload {
				return 0, errors.New("event too large")
			}
			frame.Write(line)
			if err == bufio.ErrBufferFull {
				continue
			}
			if err != nil && err != io.EOF {
				return 0, err
			}
			if len(bytes.TrimSpace(line)) == 0 || err == io.EOF {
				break
			}
		}
		if frame.Len() == 0 {
			return 0, io.EOF
		}
		raw := frame.Bytes()
		var parts []string
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "data:") {
				parts = append(parts, strings.TrimSpace(line[5:]))
			}
		}
		var event struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal([]byte(strings.Join(parts, "\n")), &event)
		if event.Type == "error" || event.Type == "response.failed" {
			raw = []byte(fmt.Sprintf("data: {\"type\":%q,\"error\":{\"message\":\"Upstream request failed\",\"type\":\"adapter_error\"}}\n\n", event.Type))
		} else {
			for _, secret := range s.secrets {
				if secret != "" {
					raw = bytes.ReplaceAll(raw, []byte(secret), []byte("[redacted]"))
				}
			}
		}
		s.pending = raw
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}
