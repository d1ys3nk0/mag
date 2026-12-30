package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/contextusage"
	"github.com/d1ys3nk0/mag/internal/metrics"
)

const observationLimit = 1 << 20

type Recorder func(context.Context, metrics.Event)

type turn struct {
	start                                           time.Time
	first                                           time.Duration
	model                                           string
	requestedModel                                  string
	usage                                           map[string]uint64
	outcome                                         string
	session                                         *metrics.Session
	group, subscription                             string
	operation                                       string
	status                                          int
	bytesIn, bytesOut                               uint64
	consumption                                     map[string]float64
	embeddingTexts                                  float64
	hasEmbeddingTexts, connection, compatMonitoring bool
}

type usageEnvelope struct {
	Input         *uint64  `json:"input_tokens"`
	Output        *uint64  `json:"output_tokens"`
	Prompt        *uint64  `json:"prompt_tokens"`
	Completion    *uint64  `json:"completion_tokens"`
	Total         *uint64  `json:"total_tokens"`
	Seconds       *float64 `json:"seconds"`
	PromptDetails struct {
		Cached *uint64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionDetails struct {
		Reasoning *uint64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	InputDetails struct {
		Cached *uint64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
	OutputDetails struct {
		Reasoning *uint64 `json:"reasoning_tokens"`
	} `json:"output_tokens_details"`
}

type responseObservation struct {
	ID       string          `json:"id"`
	Model    string          `json:"model"`
	Status   string          `json:"status"`
	Error    json.RawMessage `json:"error"`
	Duration *float64        `json:"duration"`
	Usage    *usageEnvelope  `json:"usage"`
}

type responseEvent struct {
	Type       string              `json:"type"`
	Delta      string              `json:"delta"`
	ResponseID string              `json:"response_id"`
	Response   responseObservation `json:"response"`
}

var metricModel = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,119}$`)

func (t *turn) observe(e responseEvent) bool {
	if t.first == 0 && e.Delta != "" && (e.Type == "response.output_text.delta" ||
		e.Type == "response.reasoning_text.delta" || e.Type == "response.reasoning_summary_text.delta" ||
		e.Type == "response.function_call_arguments.delta" || e.Type == "response.refusal.delta") {
		t.first = time.Since(t.start)
	}
	switch e.Type {
	case "response.completed":
		t.outcome = "success"
	case "response.failed", "response.incomplete", "error", "response.error":
		t.outcome = "error"
	case "response.cancelled", "response.canceled":
		t.outcome = "canceled"
	default:
		return false
	}
	t.response(e.Response)
	return true
}

func (t *turn) response(r responseObservation) {
	if t.model == "" && metricModel.MatchString(r.Model) {
		t.model = r.Model
	}
	if t.operation == "transcriptions" && r.Duration != nil && *r.Duration >= 0 {
		t.addConsumption("audio_seconds", *r.Duration)
	}
	if r.Usage == nil {
		return
	}
	u := r.Usage
	if t.operation == "transcriptions" && u.Seconds != nil && *u.Seconds >= 0 {
		t.addConsumption("audio_seconds", *u.Seconds)
	}
	for name, values := range map[string][]*uint64{
		"input":        {u.Input, u.Prompt},
		"output":       {u.Output, u.Completion},
		"total":        {u.Total},
		"cached_input": {u.InputDetails.Cached, u.PromptDetails.Cached},
		"reasoning":    {u.OutputDetails.Reasoning, u.CompletionDetails.Reasoning},
	} {
		for _, v := range values {
			if v == nil {
				continue
			}
			if t.usage == nil {
				t.usage = make(map[string]uint64)
			}
			t.usage[name] = *v
			break
		}
	}

}

func (t *turn) addConsumption(unit string, value float64) {
	if t.consumption == nil {
		t.consumption = make(map[string]float64)
	}
	t.consumption[unit] = value
}

func (t *turn) missingUsage() []string {
	var missing []string
	switch t.operation {
	case "responses", "compact", "chat_completions", "response.create":
		for _, kind := range []string{"input", "output"} {
			if _, observed := t.usage[kind]; !observed {
				missing = append(missing, kind+"_tokens")
			}
		}
	case "embeddings":
		if t.hasEmbeddingTexts && t.outcome == "success" {
			t.addConsumption("texts", t.embeddingTexts)
		} else {
			missing = append(missing, "texts")
		}
		if _, observed := t.usage["input"]; !observed {
			missing = append(missing, "input_tokens")
		}
	case "transcriptions":
		if _, observed := t.consumption["audio_seconds"]; !observed {
			missing = append(missing, "audio_seconds")
		}
	}
	return missing
}

func (t *turn) finish(ctx context.Context, rec Recorder, transport, fallback string) {
	if rec == nil {
		return
	}
	if !metricModel.MatchString(t.model) {
		t.model = "_unknown"
	}
	if t.outcome == "" {
		t.outcome = fallback
	}
	if t.session != nil {
		t.session.Started = t.start
	}
	var missing []string
	if t.outcome != "denied" {
		missing = t.missingUsage()
	}
	rec(ctx, metrics.Event{Operation: t.operation, Status: t.status, Connection: t.connection, BytesIn: t.bytesIn, BytesOut: t.bytesOut,
		RequestedModel: t.requestedModel, Started: t.start,
		Consumption: t.consumption, Unknown: missing, Group: t.group, Subscription: t.subscription, Session: t.session, Model: t.model, Transport: transport, Outcome: t.outcome,
		Usage: t.usage, Duration: time.Since(t.start), FirstToken: t.first})
}

type observedBody struct {
	terminal  func()
	quota     func([]byte)
	readError error
	io.ReadCloser
	turn                      *turn
	sse                       bool
	detectSSE                 bool
	streamPrefix              string
	json                      bool
	data                      []byte
	line                      []byte
	discardLine, discardEvent bool
	eof                       bool
}

func observeBody(response *http.Response, t *turn, terminal func()) *observedBody {
	if t == nil {
		t = &turn{}
	}
	if terminal == nil {
		terminal = func() {}
	}
	media, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	encoded := response.Header.Get("Content-Encoding")
	transparent := encoded == "" || strings.EqualFold(encoded, "identity")
	return &observedBody{ReadCloser: response.Body, turn: t, terminal: terminal, sse: transparent && media == "text/event-stream",
		detectSSE: transparent && (media == "" || media == "text/plain"),
		json:      transparent && (media == "application/json" || media == "" || strings.HasSuffix(media, "+json"))}
}

func observeQuota(body *observedBody, source Source) {
	if body == nil || source == nil {
		return
	}
	body.quota = func(event []byte) {
		if isWebSocketQuotaError(event) {
			notifyQuotaRejected(source, time.Time{})
		}
	}
}

func (b *observedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	raw := p[:n]
	if b.detectSSE {
		raw = b.classifyStream(raw)
	}
	if b.sse {
		b.readSSE(raw)
	} else if b.json {
		if len(b.data)+len(raw) > observationLimit {
			b.data, b.json = nil, false
		} else {
			b.data = append(b.data, raw...)
		}
	}
	if err == io.EOF {
		b.eof = true
		if !b.sse {
			b.observeJSON()
			if b.turn.outcome == "" {
				b.turn.outcome = "success"
			}
			b.terminal()
		}
	} else if err != nil {
		b.readError = err
	}
	return n, err
}

// Sniff only enough bytes to identify an SSE field. Read still returns each
// upstream chunk immediately, even when the field name crosses a read boundary.
func (b *observedBody) classifyStream(raw []byte) []byte {
	if b.streamPrefix == "" {
		raw = bytes.TrimLeft(raw, " \t\r\n")
	}
	for len(raw) > 0 {
		b.streamPrefix += string(raw[:1])
		raw = raw[1:]
		potential := false
		for _, marker := range []string{":", "data:", "event:", "id:", "retry:"} {
			if marker == b.streamPrefix {
				b.sse, b.detectSSE, b.json = true, false, false
				b.readSSE([]byte(b.streamPrefix))
				b.streamPrefix = ""
				return raw
			}
			potential = potential || strings.HasPrefix(marker, b.streamPrefix)
		}
		if !potential {
			b.detectSSE = false
			if b.json {
				b.data = append(b.data, b.streamPrefix...)
			}
			b.streamPrefix = ""
			return raw
		}
	}
	return nil
}

func (b *observedBody) readSSE(raw []byte) {
	for len(raw) > 0 && b.turn.outcome == "" {
		chunk, rest, newline := bytes.Cut(raw, []byte{'\n'})
		if len(chunk)+len(b.line) > observationLimit || b.discardLine {
			b.discardLine = true
			b.discardEvent = true
		} else {
			b.line = append(b.line, chunk...)
		}
		if !newline {
			return
		}
		if !b.discardLine {
			b.sseLine(bytes.TrimSuffix(b.line, []byte{'\r'}))
		}
		b.line, b.discardLine = b.line[:0], false
		raw = rest
	}
}

func (b *observedBody) sseLine(line []byte) {
	if len(line) == 0 {
		if !b.discardEvent {
			if b.quota != nil {
				b.quota(b.data)
			}
			if b.turn.operation == "chat_completions" {
				var response responseObservation
				if json.Unmarshal(b.data, &response) == nil {
					b.turn.response(response)
					if len(response.Error) != 0 && !bytes.Equal(response.Error, []byte("null")) {
						b.turn.outcome = "error"
					}
				} else if bytes.Equal(bytes.TrimSpace(b.data), []byte("[DONE]")) {
					b.turn.outcome = "success"
					b.terminal()
				}
			}
			var event responseEvent
			if json.Unmarshal(b.data, &event) == nil {
				if b.turn.observe(event) {
					b.terminal()
				}
			}
		}
		b.data, b.discardEvent = b.data[:0], false
		return
	}
	name, value, _ := bytes.Cut(line, []byte{':'})
	if string(name) != "data" || b.discardEvent {
		return
	}
	value = bytes.TrimPrefix(value, []byte{' '})
	if len(b.data)+len(value)+1 > observationLimit {
		b.discardEvent = true
		return
	}
	b.data = append(b.data, value...)
	b.data = append(b.data, '\n')
}

func (b *observedBody) observeJSON() {
	if !b.json {
		return
	}
	var response responseObservation
	if json.Unmarshal(b.data, &response) != nil {
		return
	}
	b.turn.response(response)
	if len(response.Error) != 0 && !bytes.Equal(response.Error, []byte("null")) {
		b.turn.outcome = "error"
	}
	switch response.Status {
	case "failed", "incomplete":
		b.turn.outcome = "error"
	case "cancelled", "canceled":
		b.turn.outcome = "canceled"
	}
}

type wsTurn struct {
	turn
	responseID string
	warmup     *contextusage.Context
	chatID     string
}

type warmupContext struct {
	responseID, chatID string
	context            *contextusage.Context
}

type wsObservation struct {
	group, subscription string
	metadata            *sessionObservation
	warmups             [64]warmupContext
	warmupNext          int
	settled             [64]string
	settledNext         int
	mu                  sync.Mutex
	ctx                 context.Context
	record              Recorder
	models              modelPolicy
	pending             []*wsTurn
	ended               bool
}

func listedModel(models modelPolicy, id string) bool {
	list, ok := models.(interface{ Lists(string) bool })
	return ok && list.Lists(id)
}

func (s *wsObservation) start(payload []byte, started time.Time) bool {
	if s.record == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || len(s.pending) >= 64 {
		return false
	}
	model, _ := fieldString(payload, "model")
	requestedModel := model
	if !listedModel(s.models, model) {
		model = ""
	}
	t := &wsTurn{turn: turn{start: started, model: model, requestedModel: requestedModel, group: s.group,
		subscription: s.subscription, operation: "response.create", bytesIn: uint64(len(payload))}}
	if s.metadata != nil {
		metadata := s.metadata.parse(payload)
		if metadata.warmup {
			t.warmup, t.chatID = metadata.Context, metadata.ChatID
		} else {
			for _, warmup := range s.warmups {
				if metadata.previous != "" && warmup.responseID == metadata.previous && warmup.chatID == metadata.ChatID {
					metadata.Context = contextusage.Inherit(metadata.Context, warmup.context)
					// The predecessor is a warmup, so it alone is no evidence of a prior generation.
					if metadata.Context != nil && !metadata.continuation {
						metadata.Context.Start = warmup.context.Start
					}
					break
				}
			}
			t.session = &metadata.Session
		}
	}
	s.pending = append(s.pending, t)
	return true
}

func (s *wsObservation) observe(payload []byte) {
	if s.record == nil {
		return
	}
	var event responseEvent
	if json.Unmarshal(payload, &event) != nil {
		return
	}
	id := event.ResponseID
	if id == "" {
		id = event.Response.ID
	}
	if len(id) > 256 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || (id != "" && slices.Contains(s.settled[:], id)) {
		return
	}
	index := -1
	for i, t := range s.pending {
		if id != "" && t.responseID == id {
			index = i
			break
		}
	}
	if index < 0 && (event.Type == "response.created" || event.Type == "error" || id == "" || event.Response.ID != "") {
		for i, t := range s.pending {
			if t.responseID == "" {
				index = i
				break
			}
		}
	}
	if index < 0 && id == "" && len(s.pending) == 1 {
		index = 0
	}
	if index < 0 {
		return
	}
	t := s.pending[index]
	t.bytesOut += uint64(len(payload))
	if event.Type == "response.created" {
		t.responseID = id
	}
	if t.observe(event) {
		if id != "" {
			if t.warmup != nil && t.outcome == "success" {
				s.warmups[s.warmupNext] = warmupContext{responseID: id, chatID: t.chatID, context: t.warmup}
				s.warmupNext = (s.warmupNext + 1) % len(s.warmups)
			}
			s.settled[s.settledNext] = id
			s.settledNext = (s.settledNext + 1) % len(s.settled)
		}
		t.finish(s.ctx, s.record, "websocket", "error")
		s.pending = append(s.pending[:index], s.pending[index+1:]...)
	}
}

func (s *wsObservation) finish(outcome string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ended = true
	for _, t := range s.pending {
		t.finish(s.ctx, s.record, "websocket", outcome)
	}
	s.pending = nil
}

func subscriptionIdentity(source Source) (string, string) {
	if identity, ok := source.(interface {
		GroupName() string
		SubscriptionName() string
	}); ok {
		return identity.GroupName(), identity.SubscriptionName()
	}
	return "", ""
}
