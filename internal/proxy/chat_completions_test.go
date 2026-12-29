package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestChatRequestHistory(t *testing.T) {
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-5","messages":[{"role":"user","content":"Hi"},{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":"call_1","content":"result"}]}`))
	_, _, status := normalizeChatCompletionsRequest(r)
	if status != 0 {
		t.Fatalf("status %d", status)
	}
	b, _ := io.ReadAll(r.Body)
	for _, s := range []string{`"function_call"`, `"call_id":"call_1"`, `"function_call_output"`, `"output":"result"`} {
		if !strings.Contains(string(b), s) {
			t.Fatalf("missing %s: %s", s, b)
		}
	}
}

func TestChatResponsesAggregateAndStream(t *testing.T) {
	const events = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"created_at\":123,\"model\":\"gpt-5\"}}\n\n" +
		"data: {\"type\":\"response.output_text.delta\",\"delta\":\"Hello\"}\n\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"created_at\":123,\"model\":\"gpt-5\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"Hello\"}]}],\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n"
	for _, stream := range []bool{false, true} {
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(events))}
		if err := chatCompletionsResponse(resp, stream, true, nil); err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{`"content":"Hello"`, `"prompt_tokens":2`, `"finish_reason":"stop"`} {
			if !strings.Contains(string(b), want) {
				t.Fatalf("stream %v missing %s: %s", stream, want, b)
			}
		}
		if stream && !strings.Contains(string(b), "data: [DONE]") {
			t.Fatalf("missing terminator: %s", b)
		}
	}
}

func TestChatToolOutputAndStream(t *testing.T) {
	const events = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"r\",\"model\":\"gpt-5\",\"created_at\":1}}\n\n" +
		"data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"c1\",\"name\":\"lookup\"}}\n\n" +
		"data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"{}\"}\n\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"model\":\"gpt-5\",\"created_at\":1,\"status\":\"completed\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"c1\",\"name\":\"lookup\",\"arguments\":\"{}\"}]}}\n\n"
	for _, stream := range []bool{false, true} {
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(events))}
		if err := chatCompletionsResponse(resp, stream, false, nil); err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{`"id":"c1"`, `"name":"lookup"`, `"arguments":"{}"`, `"finish_reason":"tool_calls"`} {
			if !strings.Contains(string(b), want) {
				t.Fatalf("stream %v missing %s: %s", stream, want, b)
			}
		}
	}
}

func TestChatTypedContentHistory(t *testing.T) {
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-5","messages":[{"role":"system","content":[{"type":"text","text":"follow"}]},{"role":"user","content":[{"type":"text","text":"see"},{"type":"image_url","image_url":{"url":"data:image/png;base64,abc","detail":"high"}}]},{"role":"assistant","content":[{"type":"text","text":"done"}]},{"role":"tool","tool_call_id":"c1","content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}]}`))
	_, _, status := normalizeChatCompletionsRequest(r)
	if status != 0 {
		t.Fatalf("status %d", status)
	}
	b, _ := io.ReadAll(r.Body)
	for _, want := range []string{`"type":"input_image"`, `"image_url":"data:image/png;base64,abc"`, `"detail":"high"`, `"type":"input_text"`, `"type":"output_text"`, `"output":"onetwo"`} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("missing %s: %s", want, b)
		}
	}
}

func TestChatRejectsUnsupportedContent(t *testing.T) {
	for _, content := range []string{`[{"type":"input_audio","input_audio":{}}]`, `[{"type":"text","text":"ok","extra":true}]`, `[{"type":"image_url","image_url":{"url":"x","detail":"invalid"}}]`} {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-5","messages":[{"role":"user","content":`+content+`}]} `))
		_, _, status := normalizeChatCompletionsRequest(r)
		if status != http.StatusBadRequest {
			t.Fatalf("content %s: got status %d", content, status)
		}
	}
}

func TestChatUpstreamFailurePreservesRetryAndRedacts(t *testing.T) {
	resp := &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": []string{"12"}}, Body: io.NopCloser(strings.NewReader("secret"))}
	if err := chatCompletionsResponse(resp, true, false, []string{"secret"}); err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	if resp.Header.Get("Retry-After") != "12" || strings.Contains(string(b), "secret") || !json.Valid(b) {
		t.Fatalf("headers %v, body %s", resp.Header, b)
	}
}

type closeTrackingBody struct {
	io.Reader
	closed bool
}

func (b *closeTrackingBody) Close() error { b.closed = true; return nil }
func TestChatStreamCloseClosesUpstream(t *testing.T) {
	source := &closeTrackingBody{Reader: strings.NewReader("")}
	resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: source}
	if err := chatCompletionsResponse(resp, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if !source.closed {
		t.Fatal("upstream body left open")
	}
}

func TestChatRejectsUnsupportedToolFields(t *testing.T) {
	r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-5","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}},"extra":true}]}`))
	_, _, status := normalizeChatCompletionsRequest(r)
	if status != http.StatusBadRequest {
		t.Fatalf("got status %d", status)
	}
}

func TestChatCompletionTokenLimit(t *testing.T) {
	for _, tc := range []struct {
		value  string
		status int
	}{{`128`, 0}, {`0`, 400}, {`-1`, 400}, {`1.5`, 400}, {`"128"`, 400}} {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-5","messages":[{"role":"user","content":"hi"}],"max_completion_tokens":`+tc.value+`}`))
		_, _, status := normalizeChatCompletionsRequest(r)
		if status != tc.status {
			t.Fatalf("%s: status %d", tc.value, status)
		}
		if status == 0 {
			b, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(b), `"max_output_tokens":128`) {
				t.Fatalf("got %s", b)
			}
		}
	}
}

func TestChatRedactsSecretsInOutputValues(t *testing.T) {
	secret := `key"\secret`
	event, _ := json.Marshal(map[string]any{"type": "response.completed", "response": map[string]any{"id": "r", "model": "m", "created_at": 1, "status": "completed", "output": []any{map[string]any{"type": "message", "content": []any{map[string]any{"type": "output_text", "text": "before " + secret + " after"}}}}}})
	delta, _ := json.Marshal(map[string]any{"type": "response.output_text.delta", "delta": "before " + secret + " after"})
	for _, stream := range []bool{false, true} {
		raw := "data: {\"type\":\"response.created\",\"response\":{\"id\":\"r\",\"model\":\"m\",\"created_at\":1}}\n\n" + "data: " + string(delta) + "\n\n" + "data: " + string(event) + "\n\n"
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(raw))}
		if err := chatCompletionsResponse(resp, stream, false, []string{secret}); err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), "[redacted]") {
			t.Fatalf("stream %v missing redaction: %s", stream, b)
		}
		if strings.Contains(string(b), "secret") {
			t.Fatalf("stream %v leaked secret: %s", stream, b)
		}
	}
}
