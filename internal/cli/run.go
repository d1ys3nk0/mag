package cli

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/router"
	"github.com/d1ys3nk0/mag/internal/secret"
	"github.com/d1ys3nk0/mag/internal/service"
	"github.com/d1ys3nk0/mag/internal/subscription"
	usageaccount "github.com/d1ys3nk0/mag/internal/usage"
)

func runServer(ctx context.Context, m *subscription.Manager, cfg *config.Config, diagnostics io.Writer, startDrain func(time.Time)) error {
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
	store := m.Store()
	keys := clientkey.FromStore(m.Root(), store)
	if err := keys.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate client identities: %w", err)
	}
	budgets, err := usageaccount.Open(ctx, store, cfg.Usage)
	if err != nil {
		return fmt.Errorf("open usage accounting: %w", err)
	}
	totals, err := metrics.FromStore(store)
	if err != nil {
		return fmt.Errorf("open usage totals: %w", err)
	}
	defer func() {
		if err := totals.Close(); err != nil {
			fmt.Fprintln(diagnostics, "usage totals could not be persisted on shutdown")
		}
	}()
	runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	routes := router.New(cfg, reg)
	reporter := newCredentialReporter(diagnostics, routes.Revoke)
	recordUsage := func(ctx context.Context, subject usageaccount.Subject, model, svc string, started time.Time, measurement usageaccount.Measurement) {
		if subject.UserID == "" {
			return
		}
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if started.IsZero() {
			started = time.Now()
		}
		id := proxy.UsageRequestID(ctx)
		if id == "" {
			id = usageaccount.NewID()
		}
		request := usageaccount.Request{ID: id, Subject: subject, Model: model, Service: svc, Started: started}
		if err := budgets.Record(writeCtx, request, measurement); err != nil {
			reporter.persistenceFailure()
		}
	}
	routes.SetAuthorizationDenied(func(ctx context.Context, subject usageaccount.Subject, model, svc string) {
		recordUsage(ctx, subject, model, svc, time.Now(), usageaccount.Measurement{Outcome: "denied"})
	})
	monitor, err := startMonitoring(runCtx, store, cfg.Monitoring, diagnostics)
	if err != nil {
		return err
	}
	if monitor != nil {
		defer monitor.close()
	}
	record := func(ctx context.Context, event metrics.Event) {
		key := router.AuthenticatedKey(ctx)
		event.Identity = metrics.Identity{KeyID: key.ID, Alias: key.Name, Owner: ownerIdentity(key), Service: key.Service}
		if !event.Connection && event.ServiceName == "" && event.Operation != "response.cancel" {
			recordUsage(ctx, keyUsageSubject(key), event.RequestedModel, "", event.Started, proxy.UsageMeasurement(event))
		}
		if event.Group == "" {
			event.Group, _ = ctx.Value(requestGroup{}).(string)
		}
		if err := totals.Record(event); err != nil {
			reporter.persistenceFailure()
		}
		if monitor != nil && event.Session != nil {
			monitor.record(event)
		}
	}
	account := func(ctx context.Context, event metrics.Event) {
		key := router.AuthenticatedKey(ctx)
		recordUsage(ctx, keyUsageSubject(key), event.RequestedModel, "", event.Started, proxy.UsageMeasurement(event))
	}
	forward := proxy.NewUsageRouter(routes.Resolve, record, account, monitor != nil, budgets)
	var native *service.Proxy
	dispatch := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		group, _, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
		ctx := context.WithValue(req.Context(), requestGroup{}, group)
		req = req.WithContext(ctx)
		group, name, suffix, ok := routes.NativeService(req.URL.Path)
		if !ok {
			forward.ServeHTTP(w, req)
			return
		}
		key := router.AuthenticatedKey(ctx)
		if !router.AllowsService(ctx, name) {
			start := time.Now()
			recordUsage(ctx, keyUsageSubject(key), "", name, start, usageaccount.Measurement{Outcome: "denied"})
			const message = "mag: service denied"
			http.Error(w, message, http.StatusForbidden)
			record(ctx, nativeEvent(service.Event{Group: group, Service: name, Operation: "denied", Status: http.StatusForbidden,
				Outcome: "denied", Latency: time.Since(start), OutputBytes: int64(len(message) + 1)}))
			return
		}
		native.Serve(w, req, group, name, suffix, service.Caller{
			OwnerID: ownerIdentity(key), KeyID: key.ID, Lifecycle: keyLifecycle(ctx),
			UsageSubject: keyUsageSubject(key),
			Observe:      func(e service.Event) { record(ctx, nativeEvent(e)) },
		})
	})
	admission := newKeyGate(keys, func(w http.ResponseWriter, req *http.Request) (*http.Request, string) {
		return routes.AdmitKey(keys, w, req)
	}, dispatch)
	if store.Postgres {
		revocationsDone := make(chan struct{})
		go func() {
			defer close(revocationsDone)
			admission.watchRevocations(runCtx)
		}()
		defer func() { stop(); <-revocationsDone }()
	} else {
		control, err := keys.StartControl(admission.revoke)
		if err != nil {
			return fmt.Errorf("start mandatory local key control: %w", err)
		}
		defer control.Close()
	}
	native, err = service.FromStoreWithUsage(store, cfg.Groups, nil, budgets)
	if err != nil {
		return err
	}
	defer native.Close()
	nativeDone := make(chan struct{})
	go func() { defer close(nativeDone); native.Run(runCtx) }()
	defer func() { stop(); <-nativeDone }()
	stopMetrics, err := serveMetrics(runCtx, cfg.Metrics, reg, totals, monitor, func(w io.Writer) {
		routes.WriteSubscriptionMetrics(w)
		writeNativeCompletionMetrics(runCtx, w, native)
	})
	if err != nil {
		return err
	}
	defer stopMetrics()
	gate := &requestGate{handler: admission, ping: store.DB.PingContext}
	server := &http.Server{Handler: gate, ConnContext: keyConnContext, BaseContext: func(net.Listener) context.Context { return runCtx }, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, ErrorLog: log.New(io.Discard, "", 0)}
	fmt.Fprintf(diagnostics, "Listening at http://%s/<group>/v1 with scoped client keys\n", listener.Addr())
	reg.StartMaintenance(runCtx, reporter.report)
	return serveUntilStopped(ctx, server, listener, gate, cfg.Server.ShutdownTimeout, startDrain, func() { stop(); reg.StopMaintenance() }, routes.StopCredentials)
}

type requestGroup struct{}

func ownerIdentity(key clientkey.Key) string {
	return key.UserID()
}

func keyUsageSubject(key clientkey.Key) usageaccount.Subject {
	return usageaccount.Subject{UserID: key.UserID(), KeyID: key.ID, BudgetID: key.BudgetID()}
}

func nativeEvent(e service.Event) metrics.Event {
	return metrics.Event{
		Group: e.Group, ServiceName: e.Service, Operation: e.Operation, Outcome: e.Outcome,
		Transport: "http", Status: e.Status, Duration: e.Latency,
		BytesIn: uint64(e.InputBytes), BytesOut: uint64(e.OutputBytes), Consumption: e.Units, Unknown: e.Unknown,
	}
}

func writeNativeCompletionMetrics(ctx context.Context, w io.Writer, native *service.Proxy) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	events, err := native.CompletedUsage(ctx)
	fmt.Fprintln(w, "# TYPE mag_service_jobs_scrape_success gauge")
	if err != nil {
		fmt.Fprintln(w, "mag_service_jobs_scrape_success 0")
		return
	}
	fmt.Fprintln(w, "mag_service_jobs_scrape_success 1")
	rows := make([]metrics.CompletedUsage, 0, len(events))
	for _, e := range events {
		rows = append(rows, metrics.CompletedUsage{Group: e.Group, Service: e.Service, Owner: e.OwnerID,
			KeyID: e.KeyID, Outcome: e.Outcome, Units: e.Units, Missing: e.Missing, Count: e.Count})
	}
	metrics.WriteCompletedUsage(w, rows)
}

func serveMetrics(ctx context.Context, cfg config.Metrics, reg *subscription.Registry, store *metrics.Store, monitor *monitoringService, subscriptionMetrics func(io.Writer)) (func(), error) {
	if cfg.Listen == "" {
		if cfg.BearerTokenFile != "" || cfg.BearerTokenEnv != "" {
			return nil, errors.New("metrics bearer token source requires metrics.listen")
		}
		return func() {}, nil
	}
	network, address := "tcp", cfg.Listen
	host := ""
	if strings.HasPrefix(cfg.Listen, "unix://") {
		network, address = "unix", strings.TrimPrefix(cfg.Listen, "unix://")
		if !filepath.IsAbs(address) {
			return nil, errors.New("metrics unix socket path must be absolute")
		}
	} else {
		var err error
		host, _, err = net.SplitHostPort(cfg.Listen)
		if err != nil {
			return nil, fmt.Errorf("invalid metrics listen address: %w", err)
		}
	}
	var token string
	if cfg.BearerTokenFile != "" || cfg.BearerTokenEnv != "" {
		var err error
		token, err = secret.Token(cfg.BearerTokenEnv, cfg.BearerTokenFile)
		if err != nil {
			return nil, fmt.Errorf("metrics bearer token: %w", err)
		}
		if len(token) < 24 {
			return nil, errors.New("metrics bearer token must contain at least 24 characters without whitespace")
		}
	} else if ip := net.ParseIP(host); network == "unix" || ip == nil || !ip.IsLoopback() {
		return nil, errors.New("non-loopback metrics listener requires metrics.bearer_token_env or metrics.bearer_token_file")
	}
	if monitor != nil && subtle.ConstantTimeCompare([]byte(token), []byte(monitor.token)) == 1 {
		return nil, errors.New("metrics and monitoring must use distinct bearer tokens")
	}
	listener, cleanup, err := listenMetrics(network, address)
	if err != nil {
		return nil, fmt.Errorf("listen for metrics: %w", err)
	}
	sources := make(map[string]metrics.StatusReader, len(reg.Subscriptions))
	for name, sub := range reg.Subscriptions {
		sources[name] = sub.Client
	}
	collection, stop := metrics.StartCollection(ctx, 5*time.Minute, sources, reg.InitialUsage)
	authorize := func(r *http.Request) bool {
		if token == "" {
			return true
		}
		return bearerAuthorized(r, token)
	}
	extra := func(w io.Writer) {
		if subscriptionMetrics != nil {
			subscriptionMetrics(w)
		}
		if monitor != nil {
			monitor.writeMetrics(w)
		}
	}
	handler := metrics.Handler(store, collection, authorize, extra)
	if monitor != nil {
		mux := http.NewServeMux()
		mux.Handle("/admin/", monitor.handler())
		mux.Handle("/", handler)
		handler = mux
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, ErrorLog: log.New(io.Discard, "", 0)}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	return func() { _ = server.Close(); <-done; stop(); cleanup() }, nil
}

func listenMetrics(network, address string) (net.Listener, func(), error) {
	if network == "tcp" {
		l, err := net.Listen(network, address)
		return l, func() {}, err
	}
	dir, err := os.Lstat(filepath.Dir(address))
	if err != nil {
		return nil, nil, err
	}
	stat, ok := dir.Sys().(*syscall.Stat_t)
	if !ok || !dir.IsDir() || dir.Mode().Perm() != 0700 || stat.Uid != uint32(os.Geteuid()) {
		return nil, nil, errors.New("metrics socket directory must be owned by the service user and mode 0700")
	}
	lockPath := address + ".lock"
	if info, err := os.Lstat(lockPath); err == nil && !info.Mode().IsRegular() {
		return nil, nil, errors.New("invalid metrics socket lock")
	} else if err != nil && !os.IsNotExist(err) {
		return nil, nil, err
	}
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = lock.Close() }
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		cleanup()
		return nil, nil, errors.New("metrics socket already in use")
	}
	if info, e := os.Lstat(address); e == nil {
		if info.Mode()&os.ModeSocket == 0 {
			cleanup()
			return nil, nil, errors.New("metrics socket path is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", address, time.Second)
		if dialErr == nil {
			_ = conn.Close()
			cleanup()
			return nil, nil, errors.New("metrics socket already in use")
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			cleanup()
			return nil, nil, fmt.Errorf("probe metrics socket: %w", dialErr)
		}
		if err = os.Remove(address); err != nil {
			cleanup()
			return nil, nil, err
		}
	} else if !os.IsNotExist(e) {
		cleanup()
		return nil, nil, e
	}
	listener, err := net.Listen("unix", address)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	if err = os.Chmod(address, 0600); err != nil {
		_ = listener.Close()
		cleanup()
		return nil, nil, err
	}
	return listener, cleanup, nil
}

type credentialReporter struct {
	mu                     sync.Mutex
	out                    io.Writer
	revoke                 func(string)
	lastRetry              map[string]time.Time
	lastPersistenceFailure time.Time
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

func (r *credentialReporter) persistenceFailure() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if now.Sub(r.lastPersistenceFailure) >= time.Minute {
		fmt.Fprintln(r.out, "usage totals could not be persisted")
		r.lastPersistenceFailure = now
	}
}
