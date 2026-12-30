package cli

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
)

// runWithinDrainDeadline includes resource cleanup in the process shutdown
// budget. On timeout, the command can exit even if a cleanup call is blocked.
func runWithinDrainDeadline(run func(func(time.Time)) error) error {
	draining := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(func(deadline time.Time) { draining <- deadline })
	}()
	select {
	case err := <-done:
		return err
	case deadline := <-draining:
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case err := <-done:
			return err
		case <-timer.C:
			return context.DeadlineExceeded
		}
	}
}

func serveUntilStopped(ctx context.Context, server *http.Server, listener net.Listener, gate *requestGate, timeout time.Duration, startDrain func(time.Time), stop, stopCredentials func()) error {
	defer stopCredentials()
	defer stop()
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	var serveErr error
	select {
	case serveErr = <-stopped:
	case <-ctx.Done():
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	if timeout == 0 {
		timeout = config.DefaultShutdownTimeout
	}
	deadline := time.Now().Add(timeout)
	shutdown, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if startDrain != nil {
		startDrain(deadline)
	}
	if err := gate.drain(shutdown); err != nil {
		gate.forceClose()
		_ = server.Close()
		return errors.Join(serveErr, err)
	}
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		return errors.Join(serveErr, err)
	}
	return serveErr
}

// requestGate counts in-flight handlers, including handlers serving hijacked connections.
type requestGate struct {
	handler http.Handler
	ping    func(context.Context) error

	mu     sync.Mutex
	done   chan struct{}
	active int
	conns  map[net.Conn]int
}

func (g *requestGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, _ := r.Context().Value(keyConnection{}).(net.Conn)
	g.mu.Lock()
	if g.done != nil {
		g.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	g.active++
	if conn != nil {
		if g.conns == nil {
			g.conns = make(map[net.Conn]int)
		}
		g.conns[conn]++
	}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.active--
		if conn != nil {
			if g.conns[conn]--; g.conns[conn] == 0 {
				delete(g.conns, conn)
			}
		}
		if g.active == 0 && g.done != nil {
			close(g.done)
		}
		g.mu.Unlock()
	}()
	if r.URL.Path == "/readyz" && g.ping != nil {
		g.ready(w, r)
		return
	}
	g.handler.ServeHTTP(w, r)
}

func (g *requestGate) ready(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	err := g.ping(ctx)
	g.mu.Lock()
	draining := g.done != nil
	g.mu.Unlock()
	if err != nil || draining {
		http.Error(w, "server not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (g *requestGate) drain(ctx context.Context) error {
	g.mu.Lock()
	if g.done == nil {
		g.done = make(chan struct{})
		if g.active == 0 {
			close(g.done)
		}
	}
	done := g.done
	g.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *requestGate) forceClose() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for conn := range g.conns {
		_ = conn.Close()
	}
}
