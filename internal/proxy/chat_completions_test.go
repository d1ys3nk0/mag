package proxy

import (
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
