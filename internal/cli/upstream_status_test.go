package cli_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/d1ys3nk0/mag/internal/cli"
)

func TestStatusChecksConfiguredUpstreamModels(t *testing.T) {
	const token = "synthetic-status-token"
	t.Setenv("MAG_TEST_STATUS_TOKEN", token)
	t.Setenv("MAG_HOME", t.TempDir())
	var present atomic.Bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if present.Load() {
			fmt.Fprint(w, `{"models":[{"name":"unconfigured-model"}],"data":[{"id":"local-model"},{"id":"unconfigured-model"}]}`)
		} else {
			fmt.Fprint(w, `{"data":[]}`)
		}
	}))
	defer backend.Close()
	path := filepath.Join(t.TempDir(), "config.yaml")
	config := fmt.Sprintf(`
server:
  host: 127.0.0.1
  port: 8080
upstreams:
  inference:
    provider: openai-compatible
    base_url: %s/v1/
    api_key_env: MAG_TEST_STATUS_TOKEN
    wire_api: responses
    models:
      local-model:
        display_name: Local model
        context_window: 8192
        input_modalities: [text]
groups:
  local:
    strategy: round-robin
    upstreams: [inference]
`, backend.URL)
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_CONFIG_PATH", path)
	t.Setenv("MAG_CONFIG_BSF", "")
	for _, available := range []bool{true, false} {
		present.Store(available)
		var output bytes.Buffer
		if err := cli.Run(t.Context(), []string{"status", "inference", "--json"}, &output, &output); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(output.String(), token) || strings.Contains(output.String(), "unconfigured-model") {
			t.Fatal("status disclosed a secret or unconfigured model")
		}
		var status struct {
			Upstreams []struct {
				Ready  bool
				Models []string
			}
			Groups []struct {
				Ready bool
			}
		}
		if err := json.Unmarshal(output.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		if len(status.Upstreams) != 1 || status.Upstreams[0].Ready != available ||
			len(status.Upstreams[0].Models) != 1 || status.Upstreams[0].Models[0] != "local-model" {
			t.Fatalf("unexpected upstream status: %s", output.String())
		}
		if len(status.Groups) != 1 || status.Groups[0].Ready != available {
			t.Fatalf("unexpected group status: %s", output.String())
		}
	}
}

func TestStatusChecksSeparateModelCatalogs(t *testing.T) {
	t.Setenv("MAG_HOME", t.TempDir())
	t.Setenv("MAG_TEST_STATUS_TOKEN", "fixture")
	var missing atomic.Bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/models":
			fmt.Fprint(w, `{"data":[{"id":"chat"}]}`)
		case "/v1/embeddings/models":
			fmt.Fprint(w, `{"data":[{"id":"vendor/embed"}]}`)
		case "/v1/audio/transcriptions/models":
			if missing.Load() {
				fmt.Fprint(w, `{"data":[]}`)
			} else {
				fmt.Fprint(w, `{"data":[{"id":"vendor/speech"}]}`)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	config := fmt.Sprintf(`
server:
  host: 127.0.0.1
  port: 8080
upstreams:
  inference:
    provider: openai-compatible
    base_url: %s/v1
    api_key_env: MAG_TEST_STATUS_TOKEN
    model_catalogs:
      embedding: embeddings/models
      transcription: audio/transcriptions/models
    models:
      chat:
        context_window: 8192
      vendor/embed:
        type: embedding
      vendor/speech:
        type: transcription
groups:
  local:
    strategy: round-robin
    upstreams: [inference]
`, backend.URL)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_CONFIG_PATH", path)
	t.Setenv("MAG_CONFIG_BSF", "")
	for _, available := range []bool{true, false} {
		missing.Store(!available)
		var output bytes.Buffer
		if err := cli.Run(t.Context(), []string{"status", "inference", "--json"}, &output, &output); err != nil {
			t.Fatal(err)
		}
		var status struct {
			Upstreams []struct{ Ready bool }
			Groups    []struct{ Ready bool }
		}
		if err := json.Unmarshal(output.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		if len(status.Upstreams) != 1 || status.Upstreams[0].Ready != available || len(status.Groups) != 1 || status.Groups[0].Ready != available {
			t.Fatalf("unexpected status: %s", output.String())
		}
	}
}
