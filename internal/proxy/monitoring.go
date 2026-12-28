package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/d1ys3nk0/mag/internal/contextusage"
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/klauspost/compress/zstd"
)

const requestObservationLimit = 4 << 20

type sessionObservation struct {
	metrics.Session
	warmup, codex, continuation bool
	previous                    string
	thread, session             string
}

func observeSession(r *http.Request) sessionObservation {
	group, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return sessionObservation{
		Session:      metrics.Session{Group: group, Title: safeTitle(singleHeader(r.Header, "X-Mag-Session-Title"))},
		codex:        codexOriginator(singleHeader(r.Header, "Originator")),
		continuation: codexResumed(singleHeader(r.Header, "X-Codex-Turn-Metadata")),
		thread:       safeMetadata(singleHeader(r.Header, "Thread-Id")),
		session:      safeMetadata(singleHeader(r.Header, "Session-Id")),
	}
}

func codexOriginator(origin string) bool {
	switch origin {
	case "codex_cli_rs", "codex-tui", "codex_chatgpt_desktop", "Codex Desktop":
		return true
	default:
		return false
	}
}

func codexResumed(value string) bool {
	if value == "" || len(value) > 16<<10 {
		return false
	}
	var metadata struct {
		History string `json:"history_initialization"`
	}
	if json.Unmarshal([]byte(value), &metadata) != nil {
		return false
	}
	switch metadata.History {
	case "cold_resume", "warm_fork", "cold_fork", "supplied_history":
		return true
	default:
		return false
	}
}

func singleHeader(h http.Header, name string) string {
	if values := h.Values(name); len(values) == 1 {
		return values[0]
	}
	return ""
}

func safeMetadata(value string) string {
	if value == "" || len(value) > 1024 || !utf8.ValidString(value) || strings.ContainsFunc(value, unicode.IsSpace) ||
		strings.ContainsFunc(value, unicode.IsControl) {
		return ""
	}
	return value
}

func safeTitle(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 512 || !utf8.ValidString(value) || strings.ContainsFunc(value, unicode.IsControl) {
		return ""
	}
	return value
}

func (s sessionObservation) parse(payload []byte) sessionObservation {
	var fields struct {
		Generate *bool  `json:"generate"`
		Previous string `json:"previous_response_id"`
		Metadata struct {
			Thread     string `json:"thread_id"`
			Session    string `json:"session_id"`
			Title      string `json:"thread_title"`
			Originator string `json:"originator"`
			Turn       string `json:"x-codex-turn-metadata"`
		} `json:"client_metadata"`
	}
	if json.Unmarshal(payload, &fields) == nil {
		s.warmup = fields.Generate != nil && !*fields.Generate
		s.previous = safeMetadata(fields.Previous)
		if s.thread == "" {
			s.thread = safeMetadata(fields.Metadata.Thread)
		}
		if s.session == "" {
			s.session = safeMetadata(fields.Metadata.Session)
		}
		if s.Title == "" {
			s.Title = safeTitle(fields.Metadata.Title)
		}
		s.codex = s.codex || codexOriginator(fields.Metadata.Originator)
		s.continuation = s.continuation || codexResumed(fields.Metadata.Turn)
		if s.codex && len(payload) <= requestObservationLimit {
			s.Context = contextusage.Analyze(payload)
		}
	}
	switch {
	case s.thread != "":
		s.ChatID = "thread:" + s.thread
	case s.session != "":
		s.ChatID = "session:" + s.session
	}
	if s.codex && s.Context == nil {
		s.Context = &contextusage.Context{Partial: true, Start: "uncertain"}
	}
	if s.Context != nil && s.continuation {
		s.Context.Start = "continuation"
	}
	return s
}

// capturedRequest observes bytes as the transport reads them, leaving validation,
// forwarding and the upstream's response independent of the capture limit.
type capturedRequest struct {
	io.ReadCloser
	mu              sync.Mutex
	data            []byte
	size            int64
	encoding        string
	done, discarded bool
}

func captureRequest(r *http.Request) *capturedRequest {
	body := r.Body
	if body == nil {
		body = http.NoBody
	}
	capture := &capturedRequest{ReadCloser: body, size: r.ContentLength, encoding: singleHeader(r.Header, "Content-Encoding")}
	r.Body = capture
	return capture
}

func (c *capturedRequest) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.discarded {
		if len(c.data)+n > requestObservationLimit {
			c.data, c.discarded = nil, true
		} else {
			c.data = append(c.data, p[:n]...)
			c.done = err == io.EOF || (c.size > 0 && int64(len(c.data)) == c.size)
		}
	}
	return n, err
}

func (c *capturedRequest) payload() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.done || c.discarded {
		return nil
	}
	raw := c.data
	c.data, c.discarded = nil, true
	switch strings.ToLower(strings.TrimSpace(c.encoding)) {
	case "", "identity":
		return raw
	case "gzip":
		reader, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil
		}
		defer reader.Close()
		return readObservedRequest(reader)
	case "zstd":
		reader, err := zstd.NewReader(bytes.NewReader(raw), zstd.WithDecoderMaxMemory(maxPayload+1))
		if err != nil {
			return nil
		}
		defer reader.Close()
		return readObservedRequest(reader)
	default:
		return nil
	}
}

func readObservedRequest(r io.Reader) []byte {
	raw, err := io.ReadAll(io.LimitReader(r, requestObservationLimit+1))
	if err != nil || len(raw) > requestObservationLimit {
		return nil
	}
	return raw
}
