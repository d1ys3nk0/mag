package rollout

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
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
	var once sync.Once
	sent := func() { once.Do(b.mu.RUnlock) }
	defer sent()
	if len(b.targets) == 0 {
		return nil, fmt.Errorf("no ready replicas")
	}
	target := b.targets[(b.next.Add(1)-1)%uint64(len(b.targets))]
	trace := &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { sent() }}
	req = req.Clone(httptrace.WithClientTrace(req.Context(), trace))
	req.URL.Scheme, req.URL.Host = "http", target.addr
	response, err := b.transport.RoundTrip(req)
	if err == nil && (response.StatusCode == http.StatusOK || response.StatusCode == http.StatusSwitchingProtocols) {
		target.served.Add(1)
	}
	return response, err
}

// Add targets after readiness succeeds. Retiring a target stops new
// dispatches and lets already selected requests finish writing to it.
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

type responseIdentity struct{ Account, Credential string }

func (c testClient) account(ctx context.Context, thread string) (string, error) {
	identity, err := c.identity(ctx, thread)
	return identity.Account, err
}

func (c testClient) identity(ctx context.Context, thread string) (responseIdentity, error) {
	response, err := c.response(ctx, thread, `{"model":"gpt-5","input":"hello"}`)
	if err != nil {
		return responseIdentity{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		return responseIdentity{}, fmt.Errorf("HTTP status %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	var result responseIdentity
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return responseIdentity{}, err
	}
	if result.Account != "main" && result.Account != "second" {
		return responseIdentity{}, fmt.Errorf("unexpected upstream account")
	}
	return result, nil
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

func expectUnauthorized(t *testing.T, client testClient, key string) {
	t.Helper()
	client.key = key
	response, err := client.response(t.Context(), "revoked", `{"model":"gpt-5","input":"denied"}`)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("credential that should be denied returned %d", response.StatusCode)
	}
}

func expectHistory(t *testing.T, client *http.Client, target *replica, keyID string, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			"http://"+target.monitoring+"/admin/sessions?key_id="+url.QueryEscape(keyID), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var page struct {
			Total    int
			Sessions []struct {
				TotalTokens int `json:"total_tokens"`
			}
		}
		decodeErr := json.NewDecoder(response.Body).Decode(&page)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK || decodeErr != nil {
			t.Fatalf("read candidate-written history: HTTP %d, %v", response.StatusCode, decodeErr)
		}
		if page.Total == count {
			for _, session := range page.Sessions {
				if session.TotalTokens != 9 {
					t.Fatalf("unexpected persisted session usage: %d", session.TotalTokens)
				}
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("candidate-written session count = %d, expected %d", page.Total, count)
		case <-time.After(20 * time.Millisecond):
		}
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

	for _, name := range []string{"main", "second"} {
		old.importCredential(t, name, upstream.token)
	}
	issueKey := func(target *replica, user, name string) struct{ ID, Secret string } {
		data := target.command(t, "keys", "create", "--name", name, "--user", user, "--groups-only", "default")
		var key struct{ ID, Secret string }
		if err := json.Unmarshal(data, &key); err != nil || key.ID == "" || key.Secret == "" {
			t.Fatal("unexpected key creation result")
		}
		return key
	}
	old.command(t, "users", "create", "--name", "persistent")
	old.command(t, "users", "create", "--name", "revocation")
	active := issueKey(old, "persistent", "persistent")
	revoked := issueKey(old, "revocation", "revocation")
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

	ordinary := make(chan error, 1)
	go func() {
		response, err := client.response(t.Context(), "long-http", `{"model":"gpt-5","input":"hold-ordinary"}`)
		if err == nil {
			defer response.Body.Close()
			var identity responseIdentity
			if response.StatusCode != http.StatusOK {
				err = fmt.Errorf("held request status %d", response.StatusCode)
			} else {
				err = json.NewDecoder(response.Body).Decode(&identity)
			}
		}
		ordinary <- err
	}()
	select {
	case <-upstream.startedHTTP:
	case err := <-ordinary:
		t.Fatalf("ordinary request finished before drain: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("ordinary request did not reach the upstream before drain")
	}

	// Allocate the ports while the old replica is listening and just before startup.
	next := newReplica(t, candidate, dsn, upstream)
	if next.status(probe) == http.StatusOK {
		t.Fatal("candidate is ready before startup")
	}
	next.start(t)
	next.waitStatus(t, probe, http.StatusOK)
	balancer.routeTo(old, next)
	waitTraffic(t, old, next)
	verifyAffinity(next)
	balancer.routeTo(next)
	waitTraffic(t, next)
	if err := old.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	old.waitStatus(t, probe, http.StatusServiceUnavailable)
	waitTraffic(t, next)
	next.command(t, "keys", "revoke", revoked.ID)
	expectUnauthorized(t, client, revoked.Secret)
	upstream.releaseHeld()
	if err := <-ordinary; err != nil {
		t.Fatalf("held ordinary HTTP failed during drain: %v", err)
	}
	if err := expectEvent(stream, "finished"); err != nil {
		t.Fatal(err)
	}
	if err := expectFrame(socket, "response.completed"); err != nil {
		t.Fatal(err)
	}
	expectExit(t, old)

	candidateKey := issueKey(next, "persistent", "candidate-written")
	candidateClient := client
	candidateClient.key = candidateKey.Secret
	candidateClient.base = "http://" + next.addr
	written := make(map[string]string)
	writtenCount := 0
	for len(written) < 2 && writtenCount < 10 {
		thread := fmt.Sprintf("candidate-thread-%d", writtenCount)
		account, err := candidateClient.account(t.Context(), thread)
		if err != nil {
			t.Fatal(err)
		}
		written[account] = thread
		writtenCount++
	}
	if len(written) != 2 {
		t.Fatal("candidate did not write affinity for both accounts")
	}
	next.importCredential(t, "main", upstream.candidateToken)

	rollback := newReplica(t, previous, dsn, upstream)
	rollback.start(t)
	rollback.waitStatus(t, probe, http.StatusOK)
	balancer.routeTo(next, rollback)
	waitTraffic(t, next, rollback)
	verifyAffinity(rollback)
	balancer.routeTo(rollback)
	waitTraffic(t, rollback)
	if err := next.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	expectExit(t, next)
	waitTraffic(t, rollback)
	expectHistory(t, httpClient, rollback, candidateKey.ID, writtenCount)
	candidateClient.base = "http://" + rollback.addr
	// These versions share the registry schema. The old gateway still
	// expects a legacy token, so use the original key for the same owner.
	rollbackClient := candidateClient
	if strings.HasPrefix(active.Secret, "mag_") && !strings.HasPrefix(candidateKey.Secret, "mag_") {
		t.Log("rollback to legacy token authentication: checking denial of candidate key and continued access with original key")
		expectUnauthorized(t, rollbackClient, candidateKey.Secret)
		rollbackClient.key = active.Secret
	}
	for _, account := range []string{"second", "main"} {
		actual, err := rollbackClient.identity(t.Context(), written[account])
		if err != nil || actual.Account != account {
			t.Fatalf("candidate-written affinity for %s lost after rollback: %+v, %v", account, actual, err)
		}
		if account == "main" && actual.Credential != "candidate" {
			t.Fatal("rollback did not read the OAuth credential written by the candidate")
		}
	}
	expectUnauthorized(t, client, revoked.Secret)
	for _, replica := range []*replica{old, next, rollback} {
		if _, err := os.Stat(replica.root); !os.IsNotExist(err) {
			t.Fatalf("PostgreSQL replica used its local state directory: %v", err)
		}
	}
}

func TestPostgresCoordinatedLegacyMigration(t *testing.T) {
	dsn, candidate, legacy := os.Getenv("MAG_TEST_DATABASE_URL"), os.Getenv("MAG_TEST_CANDIDATE_BINARY"), os.Getenv("MAG_TEST_LEGACY_BINARY")
	if dsn == "" || candidate == "" || legacy == "" {
		t.Skip("requires PostgreSQL, candidate and legacy binaries")
	}
	dsn = isolatedDatabase(t, dsn)
	upstream := startOrigin(t)
	old := newReplica(t, legacy, dsn, upstream)
	for _, name := range []string{"main", "second"} {
		old.importCredential(t, name, upstream.token)
	}
	var key struct{ ID, Secret string }
	if err := json.Unmarshal(old.command(t, "keys", "create", "--name", "legacy", "--group", "default"), &key); err != nil || key.ID == "" || key.Secret == "" {
		t.Fatal("unexpected legacy key creation result")
	}
	probe := &http.Client{Timeout: time.Second}
	old.start(t)
	old.waitStatus(t, probe, http.StatusOK)
	client := testClient{http: &http.Client{Timeout: 5 * time.Second}, base: "http://" + old.addr, key: key.Secret}
	account, err := client.account(t.Context(), "legacy-affinity")
	if err != nil {
		t.Fatal(err)
	}
	if err := old.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	expectExit(t, old)

	next := newReplica(t, candidate, dsn, upstream)
	next.start(t)
	next.waitStatus(t, probe, http.StatusOK)
	client.base = "http://" + next.addr
	if got, err := client.account(t.Context(), "legacy-affinity"); err != nil || got != account {
		t.Fatalf("migrated credential or affinity failed: %q, %v", got, err)
	}
	// A legacy server may become ready, but must reject the migrated key.
	rollback := newReplica(t, legacy, dsn, upstream)
	rollback.start(t)
	rollback.waitStatus(t, probe, http.StatusOK)
	legacyClient := client
	legacyClient.base = "http://" + rollback.addr
	response, err := legacyClient.response(t.Context(), "legacy-affinity", `{"model":"gpt-5","input":"denied"}`)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized && response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("legacy server accepted migrated credential: HTTP %d", response.StatusCode)
	}

	next.command(t, "limits", "set", "--key", key.ID, "--unit", "total", "--period", "lifetime", "--limit", "1")
	deadline := time.Now().Add(10 * time.Second)
	for {
		response, err = client.response(t.Context(), "legacy-affinity", `{"model":"gpt-5","input":"limited"}`)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode == http.StatusTooManyRequests {
			break
		}
		if response.StatusCode != http.StatusOK || time.Now().After(deadline) {
			t.Fatalf("migrated credential limit returned HTTP %d", response.StatusCode)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
