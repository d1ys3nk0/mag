package cli

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

type keyConnection struct{}
type keyLifecycleContext struct{}

func keyLifecycle(ctx context.Context) context.Context {
	lifecycle, _ := ctx.Value(keyLifecycleContext{}).(context.Context)
	return lifecycle
}

func keyConnContext(ctx context.Context, conn net.Conn) context.Context {
	return context.WithValue(ctx, keyConnection{}, conn)
}

type keyOperation struct {
	cancel          context.CancelFunc
	cancelLifecycle context.CancelFunc
	conn            net.Conn
	done            chan struct{}
}

type keyGate struct {
	keys    clientkey.Registry
	admit   func(http.ResponseWriter, *http.Request) (*http.Request, string)
	handler http.Handler
	mu      sync.Mutex
	closed  bool
	active  map[string]map[*keyOperation]struct{}
}

func newKeyGate(keys clientkey.Registry, admit func(http.ResponseWriter, *http.Request) (*http.Request, string), handler http.Handler) *keyGate {
	return &keyGate{keys: keys, admit: admit, handler: handler, active: make(map[string]map[*keyOperation]struct{})}
}

func (g *keyGate) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	req, id := g.admit(w, request)
	if req == nil {
		g.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(req.Context())
	conn, _ := ctx.Value(keyConnection{}).(net.Conn)
	lifecycle, cancelLifecycle := context.WithCancel(context.Background())
	op := &keyOperation{cancel: cancel, cancelLifecycle: cancelLifecycle, conn: conn, done: make(chan struct{})}
	if g.active[id] == nil {
		g.active[id] = make(map[*keyOperation]struct{})
	}
	g.active[id][op] = struct{}{}
	g.mu.Unlock()
	defer func() {
		cancelLifecycle()
		cancel()
		g.mu.Lock()
		delete(g.active[id], op)
		if len(g.active[id]) == 0 {
			delete(g.active, id)
		}
		close(op.done)
		g.mu.Unlock()
	}()
	g.handler.ServeHTTP(w, req.WithContext(context.WithValue(ctx, keyLifecycleContext{}, lifecycle)))
}

func (g *keyGate) revoke(id string) error {
	g.mu.Lock()
	if err := g.keys.Revoke(id); err != nil {
		g.mu.Unlock()
		return err
	}
	active := make([]*keyOperation, 0, len(g.active[id]))
	for op := range g.active[id] {
		active = append(active, op)
		op.stop()
	}
	g.mu.Unlock()

	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for _, op := range active {
		select {
		case <-op.done:
		case <-timeout.C:
			return errors.New("key denied, but active cutoff was not confirmed; retry revocation")
		}
	}
	return nil
}

func (op *keyOperation) stop() {
	op.cancelLifecycle()
	op.cancel()
	if op.conn != nil {
		_ = op.conn.Close()
	}
}

func (g *keyGate) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	for _, ops := range g.active {
		for op := range ops {
			op.stop()
		}
	}
}
