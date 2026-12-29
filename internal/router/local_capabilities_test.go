package router_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func TestLocalNativeOperations(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer local-secret" {
			t.Error("incorrect upstream credential")
		}
		switch r.URL.Path {
		case "/v1/responses", "/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			io.Copy(w, r.Body)
		case "/v1/embeddings":
			var input map[string]any
			if json.NewDecoder(r.Body).Decode(&input) != nil {
				t.Error("bad embeddings body")
			}
			count := 1
			if batch, ok := input["input"].([]any); ok {
				count = len(batch)
			}
			data := make([]any, count)
			for i := range data {
				data[i] = map[string]any{"index": i, "embedding": make([]float64, 1024)}
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"data": data})
		case "/v1/audio/transcriptions":
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				t.Error(err)
				return
			}
			if r.FormValue("language") != "en" || r.FormValue("prompt") != "synthetic" || r.FormValue("temperature") != "0" {
				t.Error("multipart fields lost")
			}
			file, _, err := r.FormFile("file")
			if err != nil {
				t.Error(err)
				return
			}
			defer file.Close()
			b, _ := io.ReadAll(file)
			if string(b) != "audio" {
				t.Error("audio changed")
			}
			format := r.FormValue("response_format")
			if format == "text" {
				w.Header().Set("Content-Type", "text/plain")
				io.WriteString(w, "synthetic transcript")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if format == "verbose_json" {
				io.WriteString(w, `{"text":"synthetic transcript","segments":[{"start":0,"end":1}]}`)
			} else {
				io.WriteString(w, `{"text":"synthetic transcript"}`)
			}
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer upstream.Close()
	cfg := &config.Config{Upstreams: map[string]config.Upstream{"gpu": {BaseURL: upstream.URL + "/v1", Models: map[string]config.Model{"a": {ContextWindow: 4096}, "b": {ContextWindow: 4096}, "embed": {Type: "embedding"}, "whisper": {Type: "transcription"}}}}, Groups: map[string]config.Group{"team": {Upstreams: []string{"gpu"}}}}
	reg := &subscription.Registry{Root: t.TempDir(), UpstreamTokens: map[string]string{"gpu": "local-secret"}}
	h := proxy.NewRouter(router.New(cfg, reg).Resolve, "client")
	send := func(path, typ string, body []byte, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("POST", "/team/v1/"+path, bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer client")
		r.Header.Set("Content-Type", typ)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		return w
	}
	for _, model := range []string{"a", "b"} {
		for _, path := range []string{"responses", "chat/completions"} {
			body := []byte(fmt.Sprintf(`{"model":%q,"input":"synthetic"}`, model))
			w := send(path, "application/json", body, 200)
			if !bytes.Equal(w.Body.Bytes(), body) {
				t.Fatal("chat body changed")
			}
		}
	}
	for _, tc := range []struct {
		input string
		count int
	}{{`"one"`, 1}, {`["one","two"]`, 2}} {
		w := send("embeddings", "application/json", []byte(`{"model":"embed","input":`+tc.input+`}`), 200)
		var result struct {
			Data []struct {
				Index     int       `json:"index"`
				Embedding []float64 `json:"embedding"`
			} `json:"data"`
		}
		if json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Data) != tc.count {
			t.Fatalf("bad embeddings count: got %d, want %d", len(result.Data), tc.count)
		}
		for i, vector := range result.Data {
			if vector.Index != i || len(vector.Embedding) != 1024 {
				t.Fatalf("bad embedding %d", i)
			}
		}
	}
	for _, format := range []string{"json", "verbose_json", "text"} {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		for k, v := range map[string]string{"model": "whisper", "language": "en", "prompt": "synthetic", "temperature": "0", "response_format": format} {
			form.WriteField(k, v)
		}
		part, _ := form.CreateFormFile("file", "audio.wav")
		part.Write([]byte("audio"))
		form.Close()
		w := send("audio/transcriptions", form.FormDataContentType(), body.Bytes(), 200)
		if !strings.Contains(w.Body.String(), "synthetic transcript") || format == "verbose_json" && !strings.Contains(w.Body.String(), `"start":0`) {
			t.Fatal("transcription response lost")
		}
	}
	for _, tc := range []struct {
		query string
		all   bool
	}{{"", false}, {"?type=all", true}} {
		request := httptest.NewRequest("GET", "/team/v1/models"+tc.query, nil)
		request.Header.Set("Authorization", "Bearer client")
		response := httptest.NewRecorder()
		h.ServeHTTP(response, request)
		body := response.Body.String()
		if response.Code != 200 || !strings.Contains(body, `"data"`) || !strings.Contains(body, `"id":"a"`) || strings.Contains(body, `"id":"embed"`) != tc.all || strings.Contains(body, `"id":"whisper"`) != tc.all {
			t.Fatalf("discovery %s: %s", tc.query, body)
		}
	}
	before := calls
	send("embeddings", "application/json", []byte(`{"model":"a","input":"x"}`), 400)
	send("responses", "application/json", []byte(`{"model":"embed","input":"x"}`), 400)
	if calls != before {
		t.Fatal("incompatible request reached upstream")
	}
}
