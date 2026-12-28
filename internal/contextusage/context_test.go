package contextusage

import "testing"

func TestAnalyzeClassifiedPayload(t *testing.T) {
	c := Analyze([]byte(`{"input":[{"role":"developer","content":[{"type":"input_text","text":"hello world"}],"internal_chat_message_metadata_passthrough":{"content_item_kinds":["model.base_instructions"]}},{"role":"developer","content":[{"type":"input_text","text":"hello world"}],"internal_chat_message_metadata_passthrough":{"content_item_kinds":["generic.developer_instructions"]}}],"tools":[]}`))
	if c == nil || c.Base == nil || *c.Base != 2 || c.Developer == nil || *c.Developer != 2 || c.Tools == nil || *c.Tools != 0 {
		t.Fatalf("unexpected context: %+v", c)
	}
}

func TestUnclassifiedDeveloperAndWarmup(t *testing.T) {
	warm := Analyze([]byte(`{"input":[{"role":"developer","content":[{"type":"input_text","text":"secret"}]}],"tools":[{"type":"function","name":"f"}]}`))
	current := Analyze([]byte(`{"previous_response_id":"r","input":[],"tools":[{"type":"function","name":"f"}]}`))
	got := Inherit(current, warm)
	if warm.Base != nil || warm.Developer != nil || !warm.Partial || got.Start != "continuation" || got.Tools == nil {
		t.Fatalf("warm=%+v current=%+v", warm, got)
	}
}

func TestInvalidPayload(t *testing.T) {
	if Analyze([]byte(`{`)) != nil {
		t.Fatal("invalid JSON accepted")
	}
}

func TestResponsesLiteToolsAndCompleteClassifiedContext(t *testing.T) {
	c := Analyze([]byte(`{"input":[{"type":"additional_tools","role":"developer","tools":[]},{"role":"developer","content":[{"type":"input_text","text":"hello world"}],"internal_chat_message_metadata_passthrough":{"content_item_kinds":["model.base_instructions"]}},{"role":"developer","content":[{"type":"input_text","text":"hello world"}],"internal_chat_message_metadata_passthrough":{"content_item_kinds":["generic.developer_instructions"]}}]}`))
	if c == nil || c.Tools == nil || *c.Tools != 0 || c.MCP == nil || *c.MCP != 0 || c.Partial {
		t.Fatalf("unexpected context: %+v", c)
	}
}

func TestOverlappingToolListsAreUnknown(t *testing.T) {
	c := Analyze([]byte(`{"tools":[{"type":"function","name":"f"}],"input":[{"type":"additional_tools","role":"developer","tools":[{"type":"function","name":"f"}]}]}`))
	if c == nil || c.Tools != nil || c.MCP != nil || !c.Partial {
		t.Fatalf("unexpected context: %+v", c)
	}
}
