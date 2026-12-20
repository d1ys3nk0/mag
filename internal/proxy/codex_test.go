package proxy_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/stp/internal/proxy"
)

// TestCodexClient is opt-in because it executes a locally installed Codex CLI.
// The only model endpoint is a synthetic local upstream.
func TestCodexClient(t *testing.T) {
	if os.Getenv("STP_TEST_CODEX") != "1" {
		t.Skip("set STP_TEST_CODEX=1 to run the local Codex smoke test")
	}
	codex, err := exec.LookPath("codex")
	if err != nil {
		t.Skip("codex executable unavailable")
	}
	for _, withKey := range []bool{false, true} {
		name := "no-key"
		if withKey {
			name = "with-key"
		}
		t.Run(name, func(t *testing.T) {
			received := make(chan string, 128)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received <- r.Method + " " + r.URL.Path
				if r.Header.Get("Authorization") != "Bearer upstream" {
					t.Error("incorrect upstream auth")
				}
				if r.Method != "POST" || r.URL.Path != "/responses" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_test\",\"status\":\"in_progress\",\"output\":[]}}\n\n")
				fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"STP_SMOKE_OK\",\"annotations\":[]}]}}\n\n")
				fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
			}))
			defer upstream.Close()
			u, _ := url.Parse(upstream.URL + "/responses")
			key := ""
			if withKey {
				key = "synthetic-local-key"
			}
			server := httptest.NewServer(proxy.New(source{u}, key))
			defer server.Close()
			home := t.TempDir()
			config := fmt.Sprintf("model_provider = \"stp\"\nmodel = \"gpt-5.3-codex\"\n[model_providers.stp]\nname = \"STP\"\nbase_url = %q\nwire_api = \"responses\"\nrequires_openai_auth = false\nsupports_websockets = true\n", server.URL+"/v1")
			if withKey {
				config += "env_key = \"STP_API_KEY\"\n"
			}
			if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, codex, "exec", "--ephemeral", "--no-subagents", "--skip-git-repo-check", "--color", "never", "--output-last-message", filepath.Join(home, "last.txt"), "Return the synthetic result.")
			cmd.Dir = home
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "STP_API_KEY=" + key, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost", "http_proxy=http://127.0.0.1:1", "https_proxy=http://127.0.0.1:1", "all_proxy=http://127.0.0.1:1", "no_proxy=127.0.0.1,localhost"}
			out, err := cmd.CombinedOutput()
			last, readErr := os.ReadFile(filepath.Join(home, "last.txt"))
			if err != nil || readErr != nil || strings.TrimSpace(string(last)) != "STP_SMOKE_OK" {
				t.Fatalf("codex failed: %v, output file: %v (%q)\n%s", err, readErr, last, out)
			}
			if len(received) == 0 {
				t.Fatal("Codex did not call proxy")
			}
			close(received)
			for route := range received {
				t.Log("upstream", route)
			}
		})
	}
}
