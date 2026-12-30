package rollout

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type rolloutBalancer struct {
	mu        sync.RWMutex
	targets   []*replica
	next      atomic.Uint64
	transport http.Transport
}

func (b *rolloutBalancer) RoundTrip(req *http.Request) (*http.Response, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if len(b.targets) == 0 {
		return nil, fmt.Errorf("no ready replicas")
	}
	target := b.targets[(b.next.Add(1)-1)%uint64(len(b.targets))]
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host = "http", target.addr
	response, err := b.transport.RoundTrip(req)
	if err == nil && (response.StatusCode == http.StatusOK || response.StatusCode == http.StatusSwitchingProtocols) {
		target.served.Add(1)
	}
	return response, err
}

// Only add targets after a successful readiness probe. Retiring a target waits
// for previously dispatched requests to reach response headers or upgrade,
// then routes new traffic elsewhere while the existing bodies and sockets drain.
func (b *rolloutBalancer) routeTo(targets ...*replica) {
	b.mu.Lock()
	b.targets = targets
	b.mu.Unlock()
}

type testClient struct {
	http *http.Client
	base string
	key  string
}

func (c testClient) response(ctx context.Context, thread, body string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/default/v1/responses", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Thread-Id", thread)
	req.Header.Set("Originator", "codex_cli_rs")
	return c.http.Do(req)
}

func (c testClient) socket(ctx context.Context, thread, input string) (*websocket.Conn, error) {
	headers := http.Header{"Authorization": {"Bearer " + c.key}, "Thread-Id": {thread}}
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	socket, resp, err := dialer.DialContext(ctx, "ws"+strings.TrimPrefix(c.base, "http")+"/default/v1/responses", headers)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return nil, err
	}
	_ = socket.SetReadDeadline(time.Now().Add(20 * time.Second))
	_ = socket.SetWriteDeadline(time.Now().Add(5 * time.Second))
	err = socket.WriteJSON(map[string]string{"type": "response.create", "model": "gpt-5", "input": input})
	if err != nil {
		_ = socket.Close()
		return nil, err
	}
	return socket, nil
}

func (c testClient) account(ctx context.Context, thread string) (string, error) {
	response, err := c.response(ctx, thread, `{"model":"gpt-5","input":"hello"}`)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		return "", fmt.Errorf("HTTP status %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	var result struct{ Account string }
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return "", err
	}
	if result.Account != "main" && result.Account != "second" {
		return "", fmt.Errorf("unexpected upstream account")
	}
	return result.Account, nil
}

func (c testClient) sse(ctx context.Context, thread, input string) (*bufio.Reader, io.Closer, error) {
	response, err := c.response(ctx, thread, fmt.Sprintf(`{"model":"gpt-5","input":%q,"stream":true}`, input))
	if err != nil {
		return nil, nil, err
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		return nil, nil, fmt.Errorf("SSE status %d", response.StatusCode)
	}
	return bufio.NewReader(response.Body), response.Body, nil
}

func expectEvent(reader *bufio.Reader, event string) error {
	line, err := reader.ReadString('\n')
	if err != nil {
		return err
	}
	if !strings.HasPrefix(line, "data: "+event+" ") {
		return fmt.Errorf("unexpected SSE event %q", line)
	}
	line, err = reader.ReadString('\n')
	if err == nil && line != "\n" {
		return fmt.Errorf("invalid SSE event delimiter %q", line)
	}
	return err
}

func expectFrame(socket *websocket.Conn, event string) error {
	var frame struct{ Type string }
	if err := socket.ReadJSON(&frame); err != nil {
		return err
	}
	if frame.Type != event {
		return fmt.Errorf("unexpected WebSocket frame %q", frame.Type)
	}
	return nil
}

func runTraffic(t *testing.T, client testClient) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	for transport, request := range map[string]func(context.Context) error{
		"HTTP": func(ctx context.Context) error {
			_, err := client.account(ctx, "continuous-http")
			return err
		},
		"SSE": func(ctx context.Context) error {
			reader, body, err := client.sse(ctx, "continuous-sse", "hello")
			if err != nil {
				return err
			}
			defer body.Close()
			if err := expectEvent(reader, "started"); err != nil {
				return err
			}
			return expectEvent(reader, "finished")
		},
		"WebSocket": func(ctx context.Context) error {
			socket, err := client.socket(ctx, "continuous-ws", "hello")
			if err != nil {
				return err
			}
			defer socket.Close()
			if err := expectFrame(socket, "response.created"); err != nil {
				return err
			}
			return expectFrame(socket, "response.completed")
		},
	} {
		workers.Go(func() {
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for ctx.Err() == nil {
				// Let each admitted request finish before joining the workers.
				reqCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				err := request(reqCtx)
				cancel()
				if err != nil {
					t.Errorf("continuous %s request failed: %v", transport, err)
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}
	return func() { cancel(); workers.Wait() }
}

func waitTraffic(t *testing.T, targets ...*replica) {
	t.Helper()
	baseline := make([]uint64, len(targets))
	for i, target := range targets {
		baseline[i] = target.served.Load()
	}
	for i, target := range targets {
		deadline := time.Now().Add(5 * time.Second)
		for target.served.Load() < baseline[i]+5 {
			if time.Now().After(deadline) {
				t.Fatalf("continuous traffic did not reach %s", target.addr)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func expectExit(t *testing.T, replica *replica) {
	t.Helper()
	select {
	case <-replica.done:
		if replica.exitErr != nil {
			t.Fatalf("replica did not shut down cleanly: %v", replica.exitErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("replica did not exit promptly after its streams finished")
	}
}

func expectRevoked(t *testing.T, client testClient, key string) {
	t.Helper()
	client.key = key
	response, err := client.response(t.Context(), "revoked", `{"model":"gpt-5","input":"denied"}`)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked credential returned %d", response.StatusCode)
	}
}

func TestPostgresRollingUpdateAndRollback(t *testing.T) {
	dsn, candidate := os.Getenv("MAG_TEST_DATABASE_URL"), os.Getenv("MAG_TEST_CANDIDATE_BINARY")
	if dsn == "" || candidate == "" {
		t.Skip("set MAG_TEST_DATABASE_URL and MAG_TEST_CANDIDATE_BINARY to run the process rollout")
	}
	previous := os.Getenv("MAG_TEST_PREVIOUS_BINARY")
	if previous == "" {
		previous = candidate
	}
	dsn = isolatedDatabase(t, dsn)
	upstream := startOrigin(t)
	old := newReplica(t, previous, dsn, upstream)
	next := newReplica(t, candidate, dsn, upstream)
	rollback := newReplica(t, previous, dsn, upstream)

	old.seed(t, upstream)
	issueKey := func(name string) struct{ ID, Secret string } {
		data := old.command(t, "keys", "create", "--name", name, "--group", "default")
		var key struct{ ID, Secret string }
		if err := json.Unmarshal(data, &key); err != nil || key.ID == "" || key.Secret == "" {
			t.Fatal("unexpected key creation result")
		}
		return key
	}
	active, revoked := issueKey("persistent"), issueKey("revocation")
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 20 * time.Second}
	probe := &http.Client{Transport: transport, Timeout: time.Second}
	old.start(t)
	old.waitStatus(t, probe, http.StatusOK)
	balancer := &rolloutBalancer{transport: http.Transport{DisableKeepAlives: true}}
	balancer.routeTo(old)
	lb := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(*httputil.ProxyRequest) {}, Transport: balancer})
	defer lb.Close()
	client := testClient{http: httpClient, base: lb.URL, key: active.Secret}
	stopTraffic := runTraffic(t, client)
	defer stopTraffic()
	waitTraffic(t, old)
	beforeRevoke := client
	beforeRevoke.key = revoked.Secret
	if _, err := beforeRevoke.account(t.Context(), "revocation-check"); err != nil {
		t.Fatalf("key scheduled for revocation did not work: %v", err)
	}
	affinities := make(map[string]string)
	for i := 0; i < 10 && len(affinities) < 2; i++ {
		thread := fmt.Sprintf("persistent-thread-%d", i)
		account, err := client.account(t.Context(), thread)
		if err != nil {
			t.Fatal(err)
		}
		affinities[account] = thread
	}
	if len(affinities) != 2 {
		t.Fatal("fixture did not bind threads to both subscriptions")
	}
	verifyAffinity := func(replica *replica) {
		t.Helper()
		direct := client
		direct.base = "http://" + replica.addr
		for expected, thread := range affinities {
			account, err := direct.account(t.Context(), thread)
			if err != nil || account != expected {
				t.Fatalf("affinity on %s for %s: %q, %v", replica.addr, thread, account, err)
			}
		}
	}
	stream, body, err := client.sse(t.Context(), "long-sse", "hold-open")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if err := expectEvent(stream, "started"); err != nil {
		t.Fatal(err)
	}
	socket, err := client.socket(t.Context(), "long-ws", "hold-open")
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := expectFrame(socket, "response.created"); err != nil {
		t.Fatal(err)
	}

	if next.status(probe) == http.StatusOK {
		t.Fatal("candidate is ready before startup")
	}
	next.start(t)
	next.waitStatus(t, probe, http.StatusOK)
	balancer.routeTo(old, next)
	waitTraffic(t, old, next)
	verifyAffinity(next)
	balancer.routeTo(next)
	if err := old.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	old.waitStatus(t, probe, http.StatusServiceUnavailable)
	waitTraffic(t, next)
	next.command(t, "keys", "revoke", revoked.ID)
	expectRevoked(t, client, revoked.Secret)
	upstream.releaseHeld()
	if err := expectEvent(stream, "finished"); err != nil {
		t.Fatal(err)
	}
	if err := expectFrame(socket, "response.completed"); err != nil {
		t.Fatal(err)
	}
	expectExit(t, old)

	rollback.start(t)
	rollback.waitStatus(t, probe, http.StatusOK)
	balancer.routeTo(next, rollback)
	waitTraffic(t, next, rollback)
	verifyAffinity(rollback)
	balancer.routeTo(rollback)
	if err := next.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	expectExit(t, next)
	waitTraffic(t, rollback)
	expectRevoked(t, client, revoked.Secret)
	for _, replica := range []*replica{old, next, rollback} {
		if _, err := os.Stat(replica.root); !os.IsNotExist(err) {
			t.Fatalf("PostgreSQL replica used its local state directory: %v", err)
		}
	}
}
