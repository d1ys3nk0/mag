// Package service proxies configured native HTTP services and tracks asynchronous job ownership.
package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/secret"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
)

const metadataLimit = 16 << 20

type Caller struct {
	Observe        func(Event)
	OwnerID, KeyID string
	UsageSubject   usage.Subject
	// Lifecycle is cancelled by managed revocation or shutdown independently of the connection.
	Lifecycle context.Context
}

type Event struct {
	Group, Service, OwnerID, KeyID, Operation, Outcome string
	Status                                             int
	Latency                                            time.Duration
	InputBytes, OutputBytes                            int64
	Units, Missing                                     map[string]float64
	Unknown                                            []string
	Count                                              float64
}

type backend struct {
	config.Service
	url      url.URL
	origin   string
	token    string
	deadline time.Duration
	maxBody  int64
}

type Proxy struct {
	groups    map[string]map[string]backend
	transport *http.Transport
	db        *sql.DB
	postgres  bool
	ownsDB    bool
	observe   func(Event)
	usage     *usage.Store
}

func Open(dir string, groups map[string]config.Group, observe func(Event)) (*Proxy, error) {
	db, err := state.Open(dir)
	if err != nil {
		return nil, err
	}
	p, err := FromStore(db, groups, observe)
	if err != nil {
		db.Close()
		return nil, err
	}
	p.ownsDB = true
	return p, nil
}

func FromStore(db *state.Store, groups map[string]config.Group, observe func(Event)) (*Proxy, error) {
	return FromStoreWithUsage(db, groups, observe, nil)
}

func FromStoreWithUsage(db *state.Store, groups map[string]config.Group, observe func(Event), budgets *usage.Store) (*Proxy, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	p := &Proxy{groups: make(map[string]map[string]backend), transport: transport, observe: observe, usage: budgets}
	for group, entry := range groups {
		p.groups[group] = make(map[string]backend)
		for name, cfg := range entry.Services {
			if err := cfg.Validate(); err != nil {
				return nil, fmt.Errorf("group %q service %q: %w", group, name, err)
			}
			target, _ := url.Parse(cfg.BaseURL)
			target.Path = strings.TrimRight(target.Path, "/")
			target.Host = strings.ToLower(target.Host)
			b := backend{Service: cfg, url: *target, origin: target.String() + "|" + cfg.Adapter}
			if !cfg.Unauthenticated {
				token, err := secret.Token(cfg.APIKeyEnv, cfg.APIKeyFile)
				if err != nil {
					return nil, fmt.Errorf("group %q service %q: %w", group, name, err)
				}
				b.token = token
			}
			b.maxBody = cfg.MaxBodyBytes
			if b.maxBody == 0 {
				b.maxBody = 64 << 20
				switch cfg.Adapter {
				case "pyannote":
					b.maxBody = 512 << 20
				case "gliner":
					b.maxBody = 256 << 10
				}
			}
			b.deadline = 10 * time.Minute
			if cfg.TimeoutSeconds > 0 {
				b.deadline = time.Duration(cfg.TimeoutSeconds) * time.Second
			}
			p.groups[group][name] = b
		}
	}
	if err := initJobs(db); err != nil {
		return nil, fmt.Errorf("open native job ledger: %w", err)
	}
	if budgets != nil {
		if err := initJobUsage(db, budgets.UncertainJobTimeout()); err != nil {
			return nil, fmt.Errorf("open native job usage bindings: %w", err)
		}
	}
	p.db, p.postgres = db.DB, db.Postgres
	return p, nil
}

func (p *Proxy) Close() error {
	p.transport.CloseIdleConnections()
	if p.ownsDB {
		return p.db.Close()
	}
	return nil
}

func (p *Proxy) Serve(w http.ResponseWriter, r *http.Request, group, name, suffix string, caller Caller) {
	started := time.Now()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox")
	if suffix == "" {
		suffix = "/"
	}
	e := Event{Group: group, Service: name, OwnerID: caller.OwnerID, KeyID: caller.KeyID, Operation: "route"}
	usageReq := usage.Request{Subject: caller.UsageSubject, Service: name, Started: started}
	if p.usage != nil && caller.UsageSubject.UserID != "" {
		usageReq.ID = usage.NewID()
	}
	var jobUsageStaged, issued bool
	var input byteCounter
	defer func() {
		e.Latency = time.Since(started)
		e.InputBytes = input.count.Load()
		if !jobUsageStaged {
			recordServiceUsage(p.usage, r.Context(), usageReq, e, issued)
		}
		if caller.Observe != nil {
			caller.Observe(e)
		} else if p.observe != nil {
			p.observe(e)
		}
	}()
	reject := func(status int, outcome, message string) {
		e.Status, e.Outcome = status, outcome
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(status)
		n, _ := io.WriteString(w, message+"\n")
		e.OutputBytes += int64(n)
	}
	b, ok := p.groups[group][name]
	root := "/" + group + "/" + name
	switch {
	case !ok:
		reject(http.StatusNotFound, "denied", "service not found")
		return
	case caller.OwnerID == "" || caller.KeyID == "":
		reject(http.StatusUnauthorized, "denied", "service authentication required")
		return
	case r.URL.IsAbs() || r.URL.Host != "" || r.URL.RawPath != "" || !config.ValidServicePath(suffix) ||
		(r.URL.Path != root+suffix && !(suffix == "/" && r.URL.Path == root)):
		reject(http.StatusBadRequest, "denied", "invalid service path")
		return
	}
	route, ok := b.match(r.Method, suffix)
	if !ok {
		reject(http.StatusNotFound, "denied", "service route not found")
		return
	}
	e.Operation = route.Operation
	query, err := allowedQuery(r.URL.RawQuery, route.Query)
	if err != nil {
		reject(http.StatusBadRequest, "denied", "invalid service query")
		return
	}
	if r.ContentLength > b.maxBody {
		reject(http.StatusRequestEntityTooLarge, "denied", "request body exceeds service limit")
		return
	}
	j := job{group: group, service: name, origin: b.origin, id: route.id, owner: caller.OwnerID, key: caller.KeyID}
	if route.id != "" || route.file != "" {
		ok, err := p.checkOwner(r.Context(), j, route.file)
		if err != nil {
			reject(http.StatusServiceUnavailable, "error", "job ownership unavailable")
			return
		}
		if !ok {
			reject(http.StatusNotFound, "denied", "job or file not found")
			return
		}
	}
	enforcementError := func(err error) {
		e.Status = proxy.WriteUsageError(w, err)
		e.Outcome = "error"
		if e.Status == http.StatusTooManyRequests {
			e.Outcome = "denied"
		}
	}
	// Existing job requests must remain usable after the submission budget is exhausted.
	if usageReq.ID != "" && route.id == "" && route.file == "" {
		usageReq.Units = serviceUnits(b.Adapter)
		if err := p.usage.Check(r.Context(), usageReq); err != nil {
			enforcementError(err)
			return
		}
	}
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(started.Add(b.deadline))
	defer controller.SetReadDeadline(time.Time{})
	if r.Body != nil && r.Body != http.NoBody {
		input.body = http.MaxBytesReader(w, r.Body, b.maxBody)
		defer input.Close()
	}
	var text *captureReader
	if b.Adapter == "gliner" && r.Method == http.MethodPost && input.body != nil {
		text = &captureReader{ReadCloser: input.body, remaining: 256 << 10}
		input.body = text
	}
	ctx := r.Context()
	if route.kind == "submit" && caller.Lifecycle != nil {
		// Retain the acknowledgement after a disconnect while honoring managed access cutoffs.
		ctx = caller.Lifecycle
	}
	ctx, cancel := context.WithTimeout(ctx, b.deadline)
	defer cancel()
	if b.Adapter != "" {
		if encoding := r.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "identity") {
			reject(http.StatusUnsupportedMediaType, "denied", "unsupported request encoding")
			return
		}
	}
	var submission int64
	var mayHaveSubmitted bool
	if route.kind == "submit" {
		if usageReq.ID != "" {
			if err := p.usage.Reserve(ctx, usageReq); err != nil {
				enforcementError(err)
				return
			}
			defer func() {
				if jobUsageStaged {
					return
				}
				if mayHaveSubmitted {
					e.Unknown = append(e.Unknown, "job_submission")
					return
				}
				updateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				defer cancel()
				if err := p.usage.UpdateJob(updateCtx, usageReq.ID, "terminal"); err != nil {
					slog.Warn("unused job reservation could not be released", "group", group, "service", name)
				}
			}()
		}
		submission, err = p.startSubmission(ctx, j)
		if err != nil {
			reject(http.StatusServiceUnavailable, "error", "job ledger unavailable")
			return
		}
		defer func() {
			if submission != 0 {
				p.flagUnconfirmed(j, submission)
			}
		}()
	}
	var body io.Reader
	if input.body != nil {
		body = &input
	}
	req, err := b.request(ctx, r.Method, suffix, query, body)
	if err != nil {
		reject(http.StatusBadRequest, "denied", "invalid service request")
		return
	}
	req.ContentLength = r.ContentLength
	copyHeaders(req.Header, r.Header, "Accept", "Content-Type", "Expect")
	inspect := route.kind == "submit" || route.kind == "poll" || route.kind == "cancel"
	if inspect {
		req.Header.Del("Accept")
		req.Header.Set("Accept-Encoding", "identity")
	} else {
		copyHeaders(req.Header, r.Header, "Accept-Encoding", "Range", "If-Range", "If-None-Match", "If-Modified-Since")
	}
	if b.Adapter == "" {
		copyHeaders(req.Header, r.Header, "Content-Encoding")
	}
	if r.Context().Err() != nil || ctx.Err() != nil {
		if submission != 0 && p.clearSubmission(j, submission) {
			submission = 0
		}
		reject(http.StatusServiceUnavailable, "cancelled", "service request cancelled")
		return
	}
	mayHaveSubmitted = submission != 0
	issued = true
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		var overflow *http.MaxBytesError
		switch {
		case errors.As(err, &overflow):
			reject(http.StatusRequestEntityTooLarge, "error", "request body exceeds service limit")
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			reject(http.StatusGatewayTimeout, "error", "service deadline exceeded")
		case errors.Is(r.Context().Err(), context.Canceled):
			e.Status, e.Outcome = 499, "cancelled"
		default:
			reject(http.StatusBadGateway, "error", "service unavailable")
		}
		return
	}
	defer resp.Body.Close()
	if submission != 0 && resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != 408 && resp.StatusCode != 409 {
		mayHaveSubmitted = false
		if p.clearSubmission(j, submission) {
			submission = 0
		}
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 && resp.StatusCode != http.StatusNotModified {
		reject(http.StatusBadGateway, "error", "upstream redirect refused")
		return
	}
	if resp.StatusCode == http.StatusSwitchingProtocols || (b.Adapter == "" && resp.StatusCode == http.StatusAccepted) {
		reject(http.StatusBadGateway, "error", "unsupported service response")
		return
	}
	output := io.Reader(resp.Body)
	if inspect && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		m, err := b.readMetadata(resp, root)
		if err != nil || (j.id != "" && j.id != m.id) {
			reject(http.StatusBadGateway, "error", "invalid upstream job metadata")
			return
		}
		j.id = m.id
		if submission != 0 && usageReq.ID != "" {
			j.usage = jobUsage{id: usageReq.ID, input: input.count.Load(), output: int64(len(m.body)), countJob: b.Adapter == "video"}
		}
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		err = p.metadataTransaction(commitCtx, j, m, submission)
		if err != nil {
			cancel()
			slog.Warn("native job update failed", "group", group, "service", name)
			reject(http.StatusBadGateway, "error", "upstream job could not be recorded")
			return
		}
		jobUsageStaged = j.usage.id != ""
		if err := p.syncJobUsage(commitCtx, j); err != nil {
			slog.Warn("native job usage delivery deferred", "group", group, "service", name)
		}
		cancel()
		submission = 0
		output = bytes.NewReader(m.body)
		resp.Header.Set("Content-Length", strconv.Itoa(len(m.body)))
		resp.Header.Set("Content-Type", "application/json")
		resp.Header.Del("Content-Encoding")
		resp.Header.Del("ETag")
	}
	if text != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		e.Units, e.Unknown = glinerConsumption(text, req.ContentLength)
	}
	copyHeaders(w.Header(), resp.Header, "Content-Type", "Content-Length", "Content-Encoding", "Content-Range", "Accept-Ranges",
		"Content-Disposition", "Retry-After", "ETag", "Last-Modified")
	e.Status, e.Outcome = resp.StatusCode, "success"
	if e.Status >= 400 {
		e.Outcome = "error"
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method == http.MethodHead || resp.StatusCode == http.StatusNotModified || resp.StatusCode == http.StatusNoContent {
		return
	}
	var dst io.Writer = w
	if contentType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")); contentType == "text/event-stream" {
		_ = controller.Flush()
		dst = flushWriter{writer: w, controller: controller}
	}
	e.OutputBytes, err = io.Copy(dst, output)
	if err != nil {
		e.Outcome = "error"
		if r.Context().Err() != nil {
			e.Outcome = "cancelled"
		}
	}
}

func (b backend) request(ctx context.Context, method, path, query string, body io.Reader) (*http.Request, error) {
	target := b.url
	target.Path += path
	target.RawQuery = query
	r, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return nil, err
	}
	if b.token != "" {
		r.Header.Set("Authorization", "Bearer "+b.token)
	}
	return r, nil
}

func allowedQuery(raw string, allowed []string) (string, error) {
	query, err := url.ParseQuery(raw)
	if err != nil {
		return "", err
	}
	for name, values := range query {
		if !slices.Contains(allowed, name) || len(values) != 1 {
			return "", errors.New("query parameter not allowed")
		}
	}
	return query.Encode(), nil
}

func copyHeaders(dst, src http.Header, names ...string) {
	for _, name := range names {
		if connectionHeader(src, name) {
			continue
		}
		for _, value := range src.Values(name) {
			dst.Add(name, value)
		}
	}
}

func connectionHeader(headers http.Header, name string) bool {
	for _, line := range headers.Values("Connection") {
		for token := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(name, strings.TrimSpace(token)) {
				return true
			}
		}
	}
	return false
}

func (b backend) readMetadata(resp *http.Response, root string) (metadata, error) {
	if encoding := resp.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "identity") {
		return metadata{}, errors.New("encoded upstream metadata")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, metadataLimit+1))
	if err != nil {
		return metadata{}, err
	}
	if len(body) > metadataLimit {
		return metadata{}, errors.New("upstream metadata exceeds limit")
	}
	return b.metadata(body, root)
}

func (p *Proxy) clearSubmission(j job, id int64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.db.ExecContext(ctx, p.bind(`DELETE FROM mag_job_submissions WHERE id=?`), id); err != nil {
		slog.Warn("native submission cleanup failed", "group", j.group, "service", j.service)
		return false
	}
	return true
}

func (p *Proxy) flagUnconfirmed(j job, id int64) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.db.ExecContext(ctx, p.bind(`UPDATE mag_job_submissions SET since=0 WHERE id=?`), id); err != nil {
		slog.Warn("native submission outcome unavailable", "group", j.group, "service", j.service)
	}
}

type byteCounter struct {
	body  io.ReadCloser
	count atomic.Int64
}

func (c *byteCounter) Read(out []byte) (int, error) {
	n, err := c.body.Read(out)
	c.count.Add(int64(n))
	return n, err
}

func (c *byteCounter) Close() error { return c.body.Close() }

type captureReader struct {
	io.ReadCloser
	mu        sync.Mutex
	content   bytes.Buffer
	remaining int
	complete  bool
}

func (r *captureReader) Read(out []byte) (int, error) {
	n, err := r.ReadCloser.Read(out)
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > r.remaining {
		r.remaining = -1
	} else {
		r.remaining -= n
		r.content.Write(out[:n])
	}
	r.complete = err == io.EOF
	return n, err
}

func glinerConsumption(r *captureReader, contentLength int64) (map[string]float64, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var body struct{ Text *string }
	complete := r.complete
	if contentLength > 0 {
		// The response can arrive after the declared bytes are sent but before the transport reads EOF.
		complete = int64(r.content.Len()) == contentLength
	}
	if r.remaining >= 0 && complete && json.Unmarshal(r.content.Bytes(), &body) == nil && body.Text != nil {
		return map[string]float64{"texts": 1}, nil
	}
	return nil, []string{"texts"}
}

type flushWriter struct {
	writer     http.ResponseWriter
	controller *http.ResponseController
}

func (w flushWriter) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	if err != nil {
		return n, err
	}
	return n, w.controller.Flush()
}

func (p *Proxy) reconcile(ctx context.Context) {
	pending, err := p.pending(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("native reconciliation ledger unavailable")
		}
		return
	}
	const concurrency = 4
	var workers sync.WaitGroup
	queue := make(chan job, len(pending))
	for _, j := range pending {
		queue <- j
	}
	close(queue)
	for range min(concurrency, len(pending)) {
		workers.Go(func() {
			for j := range queue {
				if ctx.Err() != nil {
					return
				}
				p.reconcileJob(ctx, j)
			}
		})
	}
	workers.Wait()
}

func (p *Proxy) reconcileJob(ctx context.Context, j job) {
	acquired, err := p.claim(ctx, &j)
	if err != nil && ctx.Err() == nil {
		slog.Warn("native reconciliation claim failed", "group", j.group, "service", j.service)
	}
	if !acquired {
		return
	}
	b, ok := p.groups[j.group][j.service]
	if ok && b.origin == j.origin {
		poll, cancel := context.WithTimeout(ctx, min(5*time.Second, b.deadline))
		ok = p.pollJob(poll, b, j)
		cancel()
	} else {
		ok = false
	}
	if _, err := p.db.ExecContext(ctx, p.bind(`UPDATE mag_jobs SET next_poll=`+p.clock()+`+5, gap=?
		WHERE group_name=? AND service=? AND origin=? AND id=? AND state='' AND next_poll=?`),
		!ok, j.group, j.service, j.origin, j.id, j.lease); err != nil && ctx.Err() == nil {
		slog.Warn("native reconciliation scheduling failed", "group", j.group, "service", j.service)
	}
}

func (p *Proxy) pollJob(ctx context.Context, b backend, j job) bool {
	req, err := b.request(ctx, http.MethodGet, b.statusPath(j.id), "", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	m, err := b.readMetadata(resp, "/"+j.group+"/"+j.service)
	if err != nil || m.id != j.id {
		return false
	}
	if err := p.metadataTransaction(ctx, j, m, 0); err != nil {
		return false
	}
	if err := p.syncJobUsage(ctx, j); err != nil {
		slog.Warn("native job usage delivery deferred", "group", j.group, "service", j.service)
	}
	return true
}
