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

var compatAllowed = map[string]bool{"model": true, "input": true, "instructions": true, "stream": true, "store": true, "include": true, "tools": true, "tool_choice": true, "reasoning": true, "previous_response_id": true, "truncation": true, "max_output_tokens": true}

func normalizeResponsesHTTPRequest(r *http.Request) (bool, int) {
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
	body, err := aggregateCompatStream(resp.Body)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	resp.Header.Set("Content-Type", "application/json")
	return nil
}

const (
	maxCompatAggregateStream = 2 * maxPayload
	maxCompatOutputItems     = 4096
)

type compatOutputItem struct {
	raw  json.RawMessage
	done bool
}

type compatOutput struct {
	items map[int]compatOutputItem
	size  int
}

func (o *compatOutput) add(index int, raw json.RawMessage, done bool) error {
	old, exists := o.items[index]
	if old.done && !done {
		return nil
	}
	size := o.size - len(old.raw) + len(raw)
	if size > maxPayload || (!exists && len(o.items) == maxCompatOutputItems) {
		return errors.New("aggregated output exceeds limits")
	}
	o.items[index] = compatOutputItem{raw: raw, done: done}
	o.size = size
	return nil
}

func (o *compatOutput) finish(raw json.RawMessage) ([]byte, error) {
	var result map[string]json.RawMessage
	if json.Unmarshal(raw, &result) != nil || result == nil {
		return nil, errors.New("invalid terminal response")
	}
	output := bytes.TrimSpace(result["output"])
	hasOutput := false
	if len(output) != 0 && output[0] == '[' {
		decoder := json.NewDecoder(bytes.NewReader(output))
		if _, err := decoder.Token(); err != nil {
			return nil, errors.New("invalid terminal output")
		}
		for count := 0; decoder.More(); count++ {
			if count == maxCompatOutputItems {
				return nil, errors.New("terminal output exceeds item limit")
			}
			var item json.RawMessage
			if err := decoder.Decode(&item); err != nil {
				return nil, errors.New("invalid terminal output")
			}
			hasOutput = true
		}
	}
	if !hasOutput {
		keys := make([]int, 0, len(o.items))
		for k := range o.items {
			keys = append(keys, k)
		}
		sort.Ints(keys)
		var merged bytes.Buffer
		merged.WriteByte('[')
		for index, k := range keys {
			if index != 0 {
				merged.WriteByte(',')
			}
			merged.Write(o.items[k].raw)
		}
		merged.WriteByte(']')
		result["output"] = merged.Bytes()
	}
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(result); err != nil {
		return nil, err
	}
	if body.Len() > maxPayload {
		return nil, errors.New("aggregated response exceeds size limit")
	}
	return bytes.TrimSuffix(body.Bytes(), []byte{'\n'}), nil
}

func aggregateCompatStream(body io.Reader) ([]byte, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 4096), maxPayload)
	output := compatOutput{items: make(map[int]compatOutputItem)}
	var data bytes.Buffer
	var frameSize, streamSize int
	var hasData bool
	for scanner.Scan() {
		line := scanner.Bytes()
		frameSize += len(line) + 1
		streamSize += len(line) + 1
		if frameSize > maxPayload || streamSize > maxCompatAggregateStream {
			return nil, errors.New("upstream stream exceeds aggregation limits")
		}
		if content, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			if hasData {
				data.WriteByte('\n')
			}
			hasData = true
			data.Write(bytes.TrimLeft(content, " "))
			continue
		}
		if len(line) != 0 {
			continue
		}
		frameSize = 0
		if !hasData {
			continue
		}
		hasData = false
		var event struct {
			Type     string          `json:"type"`
			Index    *int            `json:"output_index"`
			Item     json.RawMessage `json:"item"`
			Text     json.RawMessage `json:"text"`
			Response json.RawMessage `json:"response"`
		}
		err := json.Unmarshal(data.Bytes(), &event)
		data.Reset()
		if err != nil {
			continue
		}
		switch event.Type {
		case "response.output_item.done":
			if event.Index != nil && len(event.Item) > 0 {
				if err := output.add(*event.Index, event.Item, true); err != nil {
					return nil, err
				}
			}
		case "response.output_text.done":
			if event.Index != nil {
				item, ok := compatTextItem(event.Text)
				if ok {
					if err := output.add(*event.Index, item, false); err != nil {
						return nil, err
					}
				}
			}
		case "response.failed", "error":
			return nil, errors.New("upstream request failed")
		case "response.completed", "response.incomplete":
			return output.finish(event.Response)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, errors.New("could not read upstream event stream")
	}
	return nil, errors.New("upstream stream ended without a completed response")
}

func compatTextItem(text json.RawMessage) (json.RawMessage, bool) {
	if len(text) == 0 || bytes.Equal(text, []byte("null")) {
		text = json.RawMessage(`""`)
	}
	if text[0] != '"' {
		return nil, false
	}
	prefix := `{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":`
	suffix := `,"annotations":[]}]}`
	item := make(json.RawMessage, 0, len(prefix)+len(text)+len(suffix))
	item = append(item, prefix...)
	item = append(item, text...)
	item = append(item, suffix...)
	return item, true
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
