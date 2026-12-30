package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
)

// Track the bytes consumed or written at the client boundary, including partial transfers.
type countedBody struct {
	io.ReadCloser
	bytes atomic.Uint64
}

func (b *countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes.Add(uint64(n))
	return n, err
}

type countedResponse struct {
	http.ResponseWriter
	status int
	bytes  uint64
}

func (w *countedResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *countedResponse) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

func (w *countedResponse) WriteHeader(status int) {
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *countedResponse) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += uint64(n)
	return n, err
}

func operation(path string) string {
	switch path {
	case "/v1/models":
		return "models"
	case "/v1/responses":
		return "responses"
	case "/v1/responses/compact":
		return "compact"
	case "/v1/chat/completions":
		return "chat_completions"
	case "/v1/embeddings":
		return "embeddings"
	case "/v1/audio/transcriptions":
		return "transcriptions"
	default:
		return "unknown"
	}
}

func pathOperation(path string) string {
	if strings.HasPrefix(path, "/v1/") {
		return operation(path)
	}
	_, rest, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	return operation("/" + rest)
}

func embeddingTexts(body []byte) (float64, bool) {
	var payload struct{ Input json.RawMessage }
	if json.Unmarshal(body, &payload) != nil {
		return 0, false
	}
	input := bytes.TrimSpace(payload.Input)
	if len(input) > 0 && input[0] == '"' {
		return 1, true
	}
	var texts []json.RawMessage
	if json.Unmarshal(input, &texts) != nil || len(texts) == 0 {
		return 0, false
	}
	switch bytes.TrimSpace(texts[0])[0] {
	case '"':
		for _, text := range texts {
			if bytes.TrimSpace(text)[0] != '"' {
				return 0, false
			}
		}
	case '[':
		for _, text := range texts {
			var tokens []uint64
			if json.Unmarshal(text, &tokens) != nil || tokens == nil {
				return 0, false
			}
		}
	default:
		var tokens []uint64
		if json.Unmarshal(input, &tokens) != nil {
			return 0, false
		}
		return 1, true
	}
	return float64(len(texts)), true
}
