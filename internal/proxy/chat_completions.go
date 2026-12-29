package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
)

// normalizeChatCompletionsRequest translates the supported Chat subset into Responses input.
func normalizeChatCompletionsRequest(r *http.Request) (bool, bool, int) {
	if e := strings.TrimSpace(r.Header.Get("Content-Encoding")); e != "" && e != "identity" {
		return false, false, http.StatusUnsupportedMediaType
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxPayload+1))
	_ = r.Body.Close()
	if err != nil || len(raw) > maxPayload {
		return false, false, http.StatusBadRequest
	}
	var req map[string]json.RawMessage
	if json.Unmarshal(raw, &req) != nil || req == nil {
		return false, false, http.StatusBadRequest
	}
	allowed := map[string]bool{"model": true, "messages": true, "stream": true, "stream_options": true, "tools": true, "tool_choice": true, "reasoning_effort": true, "service_tier": true, "n": true, "max_completion_tokens": true}
	for k, v := range req {
		if !allowed[k] && string(v) != "null" {
			return false, false, http.StatusBadRequest
		}
	}
	var stream bool
	if v := req["stream"]; len(v) > 0 && string(v) != "null" && json.Unmarshal(v, &stream) != nil {
		return false, false, http.StatusBadRequest
	}
	var opts struct {
		IncludeUsage bool `json:"include_usage"`
	}
	if v := req["stream_options"]; len(v) > 0 && string(v) != "null" {
		var m map[string]json.RawMessage
		if !stream || json.Unmarshal(v, &m) != nil || m == nil || len(m) > 1 || (len(m) == 1 && m["include_usage"] == nil) || json.Unmarshal(v, &opts) != nil {
			return false, false, http.StatusBadRequest
		}
	}
	if v := req["n"]; len(v) > 0 && string(v) != "null" && string(v) != "1" {
		return false, false, http.StatusBadRequest
	}
	var model string
	if json.Unmarshal(req["model"], &model) != nil || model == "" {
		return false, false, http.StatusBadRequest
	}
	var messages []map[string]json.RawMessage
	if json.Unmarshal(req["messages"], &messages) != nil || len(messages) == 0 {
		return false, false, http.StatusBadRequest
	}
	input := []any{}
	for _, m := range messages {
		for k, v := range m {
			if k != "role" && k != "content" && k != "tool_calls" && k != "tool_call_id" && string(v) != "null" {
				return false, false, http.StatusBadRequest
			}
		}
		var role string
		if json.Unmarshal(m["role"], &role) != nil {
			return false, false, http.StatusBadRequest
		}
		switch role {
		case "system", "developer", "user", "assistant":
			if v := m["content"]; len(v) > 0 && string(v) != "null" {
				content, ok := chatContent(v, role)
				if !ok {
					return false, false, http.StatusBadRequest
				}
				input = append(input, map[string]any{"role": role, "content": content})
			}
			if v := m["tool_calls"]; len(v) > 0 && string(v) != "null" {
				if role != "assistant" {
					return false, false, http.StatusBadRequest
				}
				var calls []struct {
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				}
				if json.Unmarshal(v, &calls) != nil {
					return false, false, http.StatusBadRequest
				}
				for _, c := range calls {
					if c.Type != "function" || c.ID == "" || c.Function.Name == "" {
						return false, false, http.StatusBadRequest
					}
					input = append(input, map[string]any{"type": "function_call", "call_id": c.ID, "name": c.Function.Name, "arguments": c.Function.Arguments})
				}
			}
		case "tool":
			var id string
			content, ok := chatContent(m["content"], "tool")
			if json.Unmarshal(m["tool_call_id"], &id) != nil || id == "" || !ok {
				return false, false, http.StatusBadRequest
			}
			input = append(input, map[string]any{"type": "function_call_output", "call_id": id, "output": content})
		default:
			return false, false, http.StatusBadRequest
		}
	}
	out := map[string]any{"model": model, "input": input, "stream": stream}
	if v := req["max_completion_tokens"]; len(v) > 0 && string(v) != "null" {
		var limit int
		if json.Unmarshal(v, &limit) != nil || limit <= 0 {
			return false, false, http.StatusBadRequest
		}
		out["max_output_tokens"] = limit
	}
	if v := req["service_tier"]; len(v) > 0 {
		out["service_tier"] = v
	}
	if v := req["reasoning_effort"]; len(v) > 0 && string(v) != "null" {
		out["reasoning"] = map[string]any{"effort": v}
	}
	if v := req["tools"]; len(v) > 0 && string(v) != "null" {
		var tools []map[string]json.RawMessage
		if json.Unmarshal(v, &tools) != nil {
			return false, false, http.StatusBadRequest
		}
		translated := []any{}
		for _, tool := range tools {
			var typ string
			var function map[string]json.RawMessage
			if len(tool) != 2 || json.Unmarshal(tool["type"], &typ) != nil || typ != "function" || json.Unmarshal(tool["function"], &function) != nil || function == nil {
				return false, false, http.StatusBadRequest
			}
			for k := range function {
				if k != "name" && k != "description" && k != "parameters" && k != "strict" {
					return false, false, http.StatusBadRequest
				}
			}
			var name string
			if json.Unmarshal(function["name"], &name) != nil || name == "" {
				return false, false, http.StatusBadRequest
			}
			function["type"] = json.RawMessage(`"function"`)
			translated = append(translated, function)
		}
		out["tools"] = translated
	}
	if v := req["tool_choice"]; len(v) > 0 && string(v) != "null" {
		var s string
		if json.Unmarshal(v, &s) == nil {
			if s != "auto" && s != "none" && s != "required" {
				return false, false, http.StatusBadRequest
			}
			out["tool_choice"] = s
		} else {
			var c struct {
				Type     string `json:"type"`
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			}
			if json.Unmarshal(v, &c) != nil || c.Type != "function" || c.Function.Name == "" {
				return false, false, http.StatusBadRequest
			}
			out["tool_choice"] = map[string]any{"type": "function", "name": c.Function.Name}
		}
	}
	body, err := json.Marshal(out)
	if err != nil {
		return false, false, http.StatusBadRequest
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Set("Content-Type", "application/json")
	return stream, opts.IncludeUsage, 0
}

// chatContent translates typed text and user images without dropping unknown parts.
func chatContent(raw json.RawMessage, role string) (any, bool) {
	var text string
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, false
	}
	if json.Unmarshal(raw, &text) == nil {
		return text, true
	}
	var parts []map[string]json.RawMessage
	if json.Unmarshal(raw, &parts) != nil || len(parts) == 0 {
		return nil, false
	}
	converted := make([]any, 0, len(parts))
	var toolText strings.Builder
	for _, p := range parts {
		var typ string
		if json.Unmarshal(p["type"], &typ) != nil {
			return nil, false
		}
		switch typ {
		case "text":
			if len(p) != 2 || json.Unmarshal(p["text"], &text) != nil {
				return nil, false
			}
			if role == "tool" {
				toolText.WriteString(text)
				continue
			}
			outputType := "input_text"
			if role == "assistant" {
				outputType = "output_text"
			}
			converted = append(converted, map[string]any{"type": outputType, "text": text})
		case "image_url":
			if role != "user" || len(p) != 2 {
				return nil, false
			}
			var image map[string]json.RawMessage
			if json.Unmarshal(p["image_url"], &image) != nil {
				return nil, false
			}
			var url string
			if json.Unmarshal(image["url"], &url) != nil || url == "" {
				return nil, false
			}
			for k := range image {
				if k != "url" && k != "detail" {
					return nil, false
				}
			}
			part := map[string]any{"type": "input_image", "image_url": url}
			if rawDetail, exists := image["detail"]; exists {
				var detail string
				if json.Unmarshal(rawDetail, &detail) != nil || (detail != "auto" && detail != "low" && detail != "high") {
					return nil, false
				}
				part["detail"] = detail
			}
			converted = append(converted, part)
		default:
			return nil, false
		}
	}
	if role == "tool" {
		return toolText.String(), true
	}
	return converted, true
}

func chatCompletionsResponse(resp *http.Response, stream, includeUsage bool, secrets []string) error {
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
		resp.Header.Set("Content-Type", "text/event-stream")
		resp.Header.Set("Cache-Control", "no-cache")
		resp.Body = &chatStream{source: resp.Body, reader: bufio.NewReader(resp.Body), includeUsage: includeUsage, secrets: secrets, tools: map[int]int{}}
		return nil
	}
	defer resp.Body.Close()
	b, err := aggregateCompatStream(resp.Body)
	if err != nil {
		return err
	}
	var response map[string]any
	if json.Unmarshal(b, &response) != nil {
		return errors.New("invalid response")
	}
	response = redactChatValue(response, secrets).(map[string]any)
	result := chatResult(response)
	body, err := json.Marshal(result)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	resp.Header.Set("Content-Type", "application/json")
	return nil
}
func redactChatString(value string, secrets []string) string {
	for _, secret := range secrets {
		if secret != "" {
			value = strings.ReplaceAll(value, secret, "[redacted]")
		}
	}
	return value
}

func redactChatValue(value any, secrets []string) any {
	switch v := value.(type) {
	case string:
		return redactChatString(v, secrets)
	case []any:
		for i := range v {
			v[i] = redactChatValue(v[i], secrets)
		}
		return v
	case map[string]any:
		for k, item := range v {
			v[k] = redactChatValue(item, secrets)
		}
		return v
	default:
		return value
	}
}

func chatUsage(v any) any {
	u, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	return map[string]any{"prompt_tokens": u["input_tokens"], "completion_tokens": u["output_tokens"], "total_tokens": u["total_tokens"]}
}
func chatResult(r map[string]any) map[string]any {
	var text, refusal strings.Builder
	calls := []any{}
	if items, ok := r["output"].([]any); ok {
		for _, raw := range items {
			item, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			switch item["type"] {
			case "message":
				if content, ok := item["content"].([]any); ok {
					for _, part := range content {
						p, ok := part.(map[string]any)
						if !ok {
							continue
						}
						if s, ok := p["text"].(string); ok && p["type"] == "output_text" {
							text.WriteString(s)
						}
						if s, ok := p["refusal"].(string); ok && p["type"] == "refusal" {
							refusal.WriteString(s)
						}
					}
				}
			case "function_call":
				calls = append(calls, map[string]any{"id": item["call_id"], "type": "function", "function": map[string]any{"name": item["name"], "arguments": item["arguments"]}})
			}
		}
	}
	message := map[string]any{"role": "assistant", "content": nil, "refusal": nil}
	if text.Len() > 0 {
		message["content"] = text.String()
	}
	if refusal.Len() > 0 {
		message["refusal"] = refusal.String()
	}
	reason := "stop"
	if len(calls) > 0 {
		message["tool_calls"] = calls
		reason = "tool_calls"
	}
	if r["status"] == "incomplete" {
		reason = "length"
		if d, ok := r["incomplete_details"].(map[string]any); ok && d["reason"] == "content_filter" {
			reason = "content_filter"
		}
	}
	return map[string]any{"id": r["id"], "object": "chat.completion", "created": r["created_at"], "model": r["model"], "choices": []any{map[string]any{"index": 0, "message": message, "finish_reason": reason, "logprobs": nil}}, "usage": chatUsage(r["usage"])}
}

type chatStream struct {
	source       io.ReadCloser
	reader       *bufio.Reader
	pending      []byte
	id, model    string
	created      any
	tools        map[int]int
	includeUsage bool
	secrets      []string
	done         bool
}

func (s *chatStream) Close() error { return s.source.Close() }
func (s *chatStream) chunk(delta map[string]any, finish any) []byte {
	c := map[string]any{"id": s.id, "object": "chat.completion.chunk", "created": s.created, "model": s.model, "choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish, "logprobs": nil}}}
	if s.includeUsage {
		c["usage"] = nil
	}
	b, _ := json.Marshal(c)
	return append(append([]byte("data: "), b...), []byte("\n\n")...)
}
func (s *chatStream) Read(p []byte) (int, error) {
	for len(s.pending) == 0 && !s.done {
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
			return 0, io.ErrUnexpectedEOF
		}
		var parts []string
		for _, line := range strings.Split(frame.String(), "\n") {
			if strings.HasPrefix(line, "data:") {
				parts = append(parts, strings.TrimSpace(line[5:]))
			}
		}
		var e struct {
			Type     string         `json:"type"`
			Delta    string         `json:"delta"`
			Index    int            `json:"output_index"`
			Item     map[string]any `json:"item"`
			Response map[string]any `json:"response"`
		}
		if json.Unmarshal([]byte(strings.Join(parts, "\n")), &e) != nil {
			continue
		}
		e.Delta = redactChatString(e.Delta, s.secrets)
		if e.Item != nil {
			e.Item = redactChatValue(e.Item, s.secrets).(map[string]any)
		}
		if e.Response != nil {
			e.Response = redactChatValue(e.Response, s.secrets).(map[string]any)
		}
		switch e.Type {
		case "response.created":
			s.id, _ = e.Response["id"].(string)
			s.model, _ = e.Response["model"].(string)
			s.created = e.Response["created_at"]
			s.pending = s.chunk(map[string]any{"role": "assistant", "content": ""}, nil)
		case "response.output_text.delta":
			s.pending = s.chunk(map[string]any{"content": e.Delta}, nil)
		case "response.refusal.delta":
			s.pending = s.chunk(map[string]any{"refusal": e.Delta}, nil)
		case "response.output_item.added":
			if e.Item["type"] == "function_call" {
				idx := len(s.tools)
				s.tools[e.Index] = idx
				s.pending = s.chunk(map[string]any{"tool_calls": []any{map[string]any{"index": idx, "id": e.Item["call_id"], "type": "function", "function": map[string]any{"name": e.Item["name"], "arguments": ""}}}}, nil)
			}
		case "response.function_call_arguments.delta":
			if idx, ok := s.tools[e.Index]; ok {
				s.pending = s.chunk(map[string]any{"tool_calls": []any{map[string]any{"index": idx, "function": map[string]any{"arguments": e.Delta}}}}, nil)
			}
		case "response.completed", "response.incomplete":
			result := chatResult(e.Response)
			choice := result["choices"].([]any)[0].(map[string]any)
			reason := choice["finish_reason"]
			if len(s.tools) > 0 && reason == "stop" {
				reason = "tool_calls"
			}
			s.pending = s.chunk(map[string]any{}, reason)
			if s.includeUsage {
				b, _ := json.Marshal(map[string]any{"id": s.id, "object": "chat.completion.chunk", "created": s.created, "model": s.model, "choices": []any{}, "usage": chatUsage(e.Response["usage"])})
				s.pending = append(s.pending, append(append([]byte("data: "), b...), []byte("\n\n")...)...)
			}
			s.pending = append(s.pending, []byte("data: [DONE]\n\n")...)
			s.done = true
		case "error", "response.failed":
			s.pending = []byte("data: {\"error\":{\"message\":\"Upstream request failed\",\"type\":\"adapter_error\"}}\n\n")
			s.done = true
		}
	}
	if len(s.pending) == 0 {
		return 0, io.EOF
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}
