package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func runServer(ctx context.Context, m *subscription.Manager, cfg *config.Config, diagnostics io.Writer) error {
	reg, err := m.Start(ctx, cfg)
	if err != nil {
		return err
	}
	defer reg.Close()
	listener, err := net.Listen("tcp", net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.Port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	keys := clientkey.Open(m.Root())
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	routes := router.New(cfg, reg)
	reporter := newCredentialReporter(diagnostics, routes.Revoke)
	admission := newKeyGate(keys, func(w http.ResponseWriter, req *http.Request) (*http.Request, string) {
		return routes.AdmitKey(keys, w, req)
	}, proxy.NewRouter(routes.Resolve, ""))
	control, err := keys.StartControl(admission.revoke)
	if err != nil {
		return fmt.Errorf("start mandatory local key control: %w", err)
	}
	defer control.Close()
	gate := &requestGate{handler: admission}
	server := &http.Server{Handler: gate, ConnContext: keyConnContext, BaseContext: func(net.Listener) context.Context { return runCtx }, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, ErrorLog: log.New(io.Discard, "", 0)}
	fmt.Fprintf(diagnostics, "Listening at http://%s/<group>/v1 with scoped client keys\n", listener.Addr())
	reg.StartMaintenance(runCtx, reporter.report)
	return serveUntilStopped(ctx, server, listener, gate, func() { admission.stop(); stop(); reg.StopMaintenance() }, routes.StopCredentials)
}

func serveUntilStopped(ctx context.Context, server *http.Server, listener net.Listener, gate *requestGate, stop func(), stopCredentials func()) error {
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
	stop()
	credentialsDone := make(chan struct{})
	go func() { stopCredentials(); close(credentialsDone) }()
	shutdown, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		if serveErr == nil {
			serveErr = err
		}
	}
	if err := gate.drain(shutdown); err != nil && serveErr == nil {
		serveErr = err
	}
	<-credentialsDone
	return serveErr
}

// requestGate keeps the registry locked until even hijacked handlers have returned.
type requestGate struct {
	handler http.Handler
	mu      sync.Mutex
	closed  bool
	active  sync.WaitGroup
}

func (g *requestGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	g.active.Add(1)
	g.mu.Unlock()
	defer g.active.Done()
	g.handler.ServeHTTP(w, r)
}
func (g *requestGate) drain(ctx context.Context) error {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	done := make(chan struct{})
	go func() { g.active.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type credentialReporter struct {
	mu        sync.Mutex
	out       io.Writer
	revoke    func(string)
	lastRetry map[string]time.Time
}

func newCredentialReporter(out io.Writer, revoke func(string)) *credentialReporter {
	return &credentialReporter{out: out, revoke: revoke, lastRetry: make(map[string]time.Time)}
}
func (r *credentialReporter) report(name string, event provider.CredentialEvent) {
	switch event.Kind {
	case provider.CredentialScheduled, provider.CredentialRefreshed, provider.CredentialRetry, provider.CredentialRecovered, provider.CredentialRevoked:
	default:
		return
	}
	if event.Kind == provider.CredentialRevoked {
		r.revoke(name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if event.Kind == provider.CredentialRetry {
		now := time.Now()
		if now.Sub(r.lastRetry[name]) < time.Minute {
			return
		}
		r.lastRetry[name] = now
	}
	if event.Kind == provider.CredentialRecovered {
		delete(r.lastRetry, name)
	}
	if event.Delay > 0 {
		fmt.Fprintf(r.out, "subscription %s: credentials %s in %s\n", name, event.Kind, event.Delay)
	} else {
		fmt.Fprintf(r.out, "subscription %s: credentials %s\n", name, event.Kind)
	}
}
