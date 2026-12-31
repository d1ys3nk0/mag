package rollout

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func isolatedDatabase(t *testing.T, dsn string) string {
	t.Helper()
	address, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid rollout database URL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal("could not open rollout database")
	}
	t.Cleanup(func() { _ = db.Close() })
	schema := "rollout_" + strings.ToLower(rand.Text())
	if _, err := db.ExecContext(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create rollout schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := db.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop rollout schema: %v", err)
		}
	})
	params := address.Query()
	params.Set("search_path", schema)
	address.RawQuery = params.Encode()
	return address.String()
}

type origin struct {
	proxy, ca                         string
	token, candidateToken             string
	startedHTTP                       chan struct{}
	releaseHTTP, flushHTTP, releaseWS chan struct{}
	releaseOnce                       sync.Once
}

func startOrigin(t *testing.T) *origin {
	t.Helper()
	now := time.Now()
	claims := base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, `{"exp":%d}`, now.Add(time.Hour).Unix()))
	fixture := &origin{
		token:          "synthetic." + claims + ".rollout",
		candidateToken: "synthetic." + claims + ".candidate",
		startedHTTP:    make(chan struct{}, 1),
		releaseHTTP:    make(chan struct{}),
		flushHTTP:      make(chan struct{}),
		releaseWS:      make(chan struct{}),
	}
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		account := r.Header.Get("ChatGPT-Account-ID")
		credential := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if (credential != fixture.token && credential != fixture.candidateToken) || (account != "main" && account != "second") {
			t.Logf("synthetic origin denied %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected upstream authorization", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/backend-api/wham/usage":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"account_id":%q,"plan_type":"plus"}`, account)
		case "/backend-api/codex/responses":
			fixture.respond(w, r, account)
		default:
			http.NotFound(w, r)
		}
	}))
	ca, key := newFixtureCertificate(t)
	fixture.ca = filepath.Join(t.TempDir(), "root.pem")
	if err := os.WriteFile(fixture.ca, ca, 0600); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
	upstream.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	upstream.Config.ErrorLog = log.New(os.Stderr, "synthetic origin: ", 0)
	upstream.StartTLS()
	t.Cleanup(upstream.Close)

	// A local CONNECT proxy bridges the provider hostname to the synthetic TLS
	// origin. The MAG binaries still perform the real TLS and WebSocket handshakes.
	connect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != "chatgpt.com:443" {
			t.Logf("unexpected CONNECT request: %s %s", r.Method, r.Host)
			http.Error(w, "unexpected proxy target", http.StatusBadGateway)
			return
		}
		backend, err := net.DialTimeout("tcp", upstream.Listener.Addr().String(), 3*time.Second)
		if err != nil {
			http.Error(w, "origin unavailable", http.StatusBadGateway)
			return
		}
		defer backend.Close()
		client, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer client.Close()
		if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		if err := rw.Flush(); err != nil {
			return
		}
		done := make(chan struct{})
		go func() {
			_, _ = io.Copy(backend, rw)
			_ = backend.Close()
			close(done)
		}()
		_, _ = io.Copy(client, backend)
		_ = client.Close()
		<-done
	}))
	t.Cleanup(connect.Close)
	t.Cleanup(fixture.releaseHeld)
	fixture.proxy = connect.URL
	return fixture
}

func (o *origin) releaseHeld() {
	o.releaseOnce.Do(func() {
		close(o.releaseHTTP)
		close(o.flushHTTP)
		close(o.releaseWS)
	})
}

func (o *origin) respond(w http.ResponseWriter, r *http.Request, account string) {
	if websocket.IsWebSocketUpgrade(r) {
		socket, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer socket.Close()
		_ = socket.SetReadDeadline(time.Now().Add(20 * time.Second))
		_, message, err := socket.ReadMessage()
		if err != nil {
			return
		}
		_ = socket.WriteJSON(map[string]string{"type": "response.created", "account": account})
		if strings.Contains(string(message), "hold-open") {
			select {
			case <-o.releaseWS:
			case <-time.After(20 * time.Second):
				return
			}
		}
		_ = socket.WriteJSON(map[string]string{"type": "response.completed", "account": account})
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "invalid response request", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	if strings.Contains(string(body), `"stream":true`) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: started %s\n\n", account)
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		if strings.Contains(string(body), "hold-open") {
			select {
			case <-o.flushHTTP:
			case <-r.Context().Done():
				return
			}
		}
		fmt.Fprintf(w, "data: finished %s\n\n", account)
		return
	}
	if strings.Contains(string(body), "hold-ordinary") {
		select {
		case o.startedHTTP <- struct{}{}:
		default:
		}
		select {
		case <-o.releaseHTTP:
		case <-r.Context().Done():
			return
		}
	}
	credential := "original"
	if r.Header.Get("Authorization") == "Bearer "+o.candidateToken {
		credential = "candidate"
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"account":%q,"credential":%q,"model":"gpt-5","usage":{"input_tokens":7,"output_tokens":2}}`, account, credential)
}

func newFixtureCertificate(t *testing.T) ([]byte, []byte) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "MAG rollout fixture"},
		DNSNames: []string{"chatgpt.com"}, BasicConstraintsValid: true, IsCA: true,
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
}

const adminToken = "synthetic-rollout-monitoring-token"

type replica struct {
	binary, config, addr string
	monitoring           string
	root                 string
	env                  []string
	cmd                  *exec.Cmd
	log                  *os.File
	done                 chan struct{}
	exitErr              error
	served               atomic.Uint64
}

func newReplica(t *testing.T, binary, dsn string, origin *origin) *replica {
	t.Helper()
	dir := t.TempDir()
	root := filepath.Join(dir, "unused")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	monitor, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close()
	config := fmt.Sprintf(`---

server:
  host: 127.0.0.1
  port: %d
  shutdown_timeout: 15s
metrics:
  listen: %q
monitoring:
  admin_token_env: MAG_ROLLOUT_ADMIN_TOKEN
subscriptions:
  main: {provider: chatgpt}
  second: {provider: chatgpt}
groups:
  default: {subscriptions: [main, second], strategy: round-robin}
`, l.Addr().(*net.TCPAddr).Port, monitor.Addr().String())
	r := &replica{
		binary: binary, root: root, config: filepath.Join(dir, "config.yaml"), addr: l.Addr().String(), monitoring: monitor.Addr().String(),
		env: append(os.Environ(), "MAG_HOME="+root, "MAG_DATABASE_URL="+dsn, "MAG_ENCRYPTION_KEY="+base64.StdEncoding.EncodeToString(make([]byte, 32)),
			"MAG_ROLLOUT_ADMIN_TOKEN="+adminToken, "SSL_CERT_FILE="+origin.ca, "HTTPS_PROXY="+origin.proxy, "HTTP_PROXY="+origin.proxy, "NO_PROXY=127.0.0.1"),
	}
	if err := os.WriteFile(r.config, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	// Released binaries still use MAG_CONFIG during mixed-version and rollback tests.
	r.env = append(r.env, "MAG_CONFIG="+r.config, "MAG_CONFIG_PATH="+r.config, "MAG_CONFIG_BSF=")
	return r
}

func (r *replica) command(t *testing.T, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.binary, args...)
	cmd.Env = r.env
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v", args[0], err)
	}
	return out
}

func (r *replica) importCredential(t *testing.T, name, token string) {
	t.Helper()
	doc, err := json.Marshal(map[string]any{"tokens": map[string]string{
		"account_id": name, "access_token": token, "refresh_token": "fixture-" + name,
	}})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(file, doc, 0600); err != nil {
		t.Fatal(err)
	}
	r.command(t, "auth", name, "--file", file)
}

func (r *replica) start(t *testing.T) {
	t.Helper()
	log, err := os.Create(filepath.Join(filepath.Dir(r.config), "replica.log"))
	if err != nil {
		t.Fatal(err)
	}
	r.log = log
	t.Cleanup(func() { _ = log.Close() })
	cmd := exec.CommandContext(t.Context(), r.binary, "run")
	cmd.Env, cmd.Stdout, cmd.Stderr = r.env, log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	r.cmd = cmd
	r.done = make(chan struct{})
	go func() { r.exitErr = cmd.Wait(); close(r.done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-r.done
		if t.Failed() {
			data, _ := os.ReadFile(log.Name())
			t.Logf("replica output: %s", data)
		}
	})
}

func (r *replica) status(client *http.Client) int {
	response, err := client.Get("http://" + r.addr + "/readyz")
	if err != nil {
		return 0
	}
	_ = response.Body.Close()
	return response.StatusCode
}

func (r *replica) waitStatus(t *testing.T, client *http.Client, status int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if r.status(client) == status {
			return
		}
		select {
		case <-r.done:
			t.Fatalf("replica exited before readiness status %d: %v", status, r.exitErr)
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("replica did not reach readiness status %d", status)
}
