package proxy_test

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/proxy"
)

// TestCodexClient is opt-in because it executes a locally installed Codex CLI.
// The only model endpoint is a synthetic local upstream.
func TestCodexClient(t *testing.T) {
	if os.Getenv("MAG_TEST_CODEX") != "1" {
		t.Skip("set MAG_TEST_CODEX=1 to run the local Codex smoke test")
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
				received <- fmt.Sprintf("%s %s thread-id=%t session-id=%t", r.Method, r.URL.Path, r.Header.Get("thread-id") != "", r.Header.Get("session-id") != "")
				if r.Header.Get("Authorization") != "Bearer upstream" {
					t.Error("incorrect upstream auth")
				}
				if os.Getenv("MAG_TEST_CODEX_WEBSOCKET") == "1" && r.Method == "GET" && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
					serveSyntheticWebSocket(t, w, r)
					return
				}
				if r.Method != "POST" || r.URL.Path != "/responses" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_test\",\"status\":\"in_progress\",\"output\":[]}}\n\n")
				fmt.Fprint(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"MAG_SMOKE_OK\",\"annotations\":[]}]}}\n\n")
				fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
			}))
			defer upstream.Close()
			u, _ := url.Parse(upstream.URL + "/responses")
			key := ""
			if withKey {
				key = "synthetic-local-key"
			}
			server := httptest.NewServer(proxy.NewRouter(func(method, path string) (proxy.Route, int) {
				target, code := (source{u}).Target(method, path)
				return proxy.Route{Path: path, Target: target, Models: allowedModel("gpt-5.3-codex"), Select: func(context.Context, http.Header) (proxy.Source, int) { return source{u}, 0 }}, code
			}, key))
			defer server.Close()
			home := t.TempDir()
			config := fmt.Sprintf("model_provider = \"mag\"\nmodel = \"gpt-5.3-codex\"\n[model_providers.mag]\nname = \"MAG\"\nbase_url = %q\nwire_api = \"responses\"\nrequires_openai_auth = false\nsupports_websockets = true\n", server.URL+"/v1")
			if withKey {
				config += "env_key = \"MAG_API_KEY\"\n"
			}
			if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, codex, "exec", "--ephemeral", "--no-subagents", "--skip-git-repo-check", "--color", "never", "--output-last-message", filepath.Join(home, "last.txt"), "Return the synthetic result.")
			cmd.Dir = home
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "CODEX_HOME=" + home, "MAG_API_KEY=" + key, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "ALL_PROXY=http://127.0.0.1:1", "NO_PROXY=127.0.0.1,localhost", "http_proxy=http://127.0.0.1:1", "https_proxy=http://127.0.0.1:1", "all_proxy=http://127.0.0.1:1", "no_proxy=127.0.0.1,localhost"}
			out, err := cmd.CombinedOutput()
			last, readErr := os.ReadFile(filepath.Join(home, "last.txt"))
			if err != nil || readErr != nil || strings.TrimSpace(string(last)) != "MAG_SMOKE_OK" {
				t.Fatalf("codex failed: %v, output file: %v (%q)\n%s", err, readErr, last, out)
			}
			if len(received) == 0 {
				t.Fatal("Codex did not call proxy")
			}
			close(received)
			var routes []string
			for route := range received {
				routes = append(routes, route)
				t.Log("upstream", route)
			}
			if os.Getenv("MAG_TEST_CODEX_WEBSOCKET") == "1" && (len(routes) != 1 || !strings.HasPrefix(routes[0], "GET /responses ")) {
				t.Fatalf("expected one successful WebSocket upgrade and no fallback, got %v", routes)
			}
		})
	}
}

// serveSyntheticWebSocket implements the small RFC 6455 subset used by this
// smoke test. All messages are synthetic and the server runs on loopback.
func serveSyntheticWebSocket(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	conn, rw, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	digest := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	_, _ = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", base64.StdEncoding.EncodeToString(digest[:]))
	if err := rw.Flush(); err != nil {
		t.Error(err)
		return
	}
	header := make([]byte, 2)
	if _, err := io.ReadFull(rw, header); err != nil {
		t.Error(err)
		return
	}
	if header[0]&15 != 1 || header[1]&128 == 0 {
		t.Error("expected masked text request")
		return
	}
	size := uint64(header[1] & 127)
	if size == 126 {
		data := make([]byte, 2)
		if _, err := io.ReadFull(rw, data); err != nil {
			t.Error(err)
			return
		}
		size = uint64(binary.BigEndian.Uint16(data))
	} else if size == 127 {
		data := make([]byte, 8)
		if _, err := io.ReadFull(rw, data); err != nil {
			t.Error(err)
			return
		}
		size = binary.BigEndian.Uint64(data)
	}
	if size > 1<<20 {
		t.Error("oversized mock request")
		return
	}
	mask := make([]byte, 4)
	if _, err := io.ReadFull(rw, mask); err != nil {
		t.Error(err)
		return
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(rw, payload); err != nil {
		t.Error(err)
		return
	}
	for i := range payload {
		payload[i] ^= mask[i%4]
	}
	if !strings.Contains(string(payload), "response.create") {
		t.Error("unexpected websocket request")
		return
	}
	events := []string{
		`{"type":"response.created","response":{"id":"resp_test","status":"in_progress","output":[]}}`,
		`{"type":"response.output_item.done","output_index":0,"item":{"id":"msg_test","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"MAG_SMOKE_OK","annotations":[]}]}}`,
		`{"type":"response.completed","response":{"id":"resp_test","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`,
	}
	for _, event := range events {
		frame := []byte{0x81}
		if len(event) < 126 {
			frame = append(frame, byte(len(event)))
		} else {
			frame = append(frame, 126, byte(len(event)>>8), byte(len(event)))
		}
		frame = append(frame, event...)
		if _, err := rw.Write(frame); err != nil {
			t.Error(err)
			return
		}
	}
	if err := rw.Flush(); err != nil {
		t.Error(err)
		return
	}
	_, _ = io.Copy(io.Discard, rw)
}
