package cli

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/history"
	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/secret"
	"github.com/d1ys3nk0/mag/internal/state"
)

type monitoringService struct {
	store    *history.Store
	token    string
	stop     func()
	log      io.Writer
	failures atomic.Uint64
}

func startMonitoring(ctx context.Context, database *state.Store, cfg *config.Monitoring, diagnostics io.Writer) (*monitoringService, error) {
	if cfg == nil {
		return nil, nil
	}
	token, err := secret.Token(cfg.AdminTokenEnv, cfg.AdminTokenFile)
	if err != nil {
		return nil, fmt.Errorf("monitoring admin token: %w", err)
	}
	if len(token) < 24 || strings.HasPrefix(token, "mag_") {
		return nil, errors.New("monitoring requires a dedicated admin token of at least 24 characters outside the MAG key namespace")
	}
	store, err := history.FromStore(database)
	if err != nil {
		return nil, fmt.Errorf("open session monitoring: %w", err)
	}
	monitor := &monitoringService{store: store, token: token, stop: func() {}, log: diagnostics}
	if cfg.RetentionDays > 0 {
		prune := func() {
			if err := store.Prune(time.Now().UTC().AddDate(0, 0, -cfg.RetentionDays)); err != nil {
				monitor.persistenceFailure()
			}
		}
		prune()
		run, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		monitor.stop = func() { cancel(); <-done }
		go func() {
			defer close(done)
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-run.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}
	return monitor, nil
}

func (m *monitoringService) close() {
	m.stop()
	if err := m.store.Close(); err != nil {
		fmt.Fprintln(m.log, "session monitoring could not close its database")
	}
}

func (m *monitoringService) persistenceFailure() {
	if m.failures.Add(1) == 1 {
		fmt.Fprintln(m.log, "session monitoring could not persist an update")
	}
}

func (m *monitoringService) record(event metrics.Event) {
	session := event.Session
	usage := make(map[string]uint64, len(event.Usage))
	for kind, count := range event.Usage {
		usage[kind+"_tokens"] = count
	}
	if err := m.store.Record(history.Event{
		KeyID: event.KeyID, KeyAlias: event.Alias, Group: session.Group, ChatID: session.ChatID,
		Title: session.Title, Model: event.Model, Started: session.Started, Usage: usage, Context: session.Context,
	}); err != nil {
		m.persistenceFailure()
	}
}

func (m *monitoringService) writeMetrics(w io.Writer) {
	snapshot, err := m.store.Snapshot()
	fmt.Fprintln(w, "# TYPE mag_session_scrape_success gauge")
	if err != nil {
		fmt.Fprintln(w, "mag_session_scrape_success 0")
		return
	}
	fmt.Fprintln(w, "mag_session_scrape_success 1")
	metrics.WriteSessionMetrics(w, snapshot, m.failures.Load())
}

func bearerAuthorized(r *http.Request, token string) bool {
	values := r.Header.Values("Authorization")
	if len(values) != 1 || token == "" {
		return false
	}
	scheme, received, ok := strings.Cut(values[0], " ")
	return ok && strings.EqualFold(scheme, "Bearer") && subtle.ConstantTimeCompare([]byte(received), []byte(token)) == 1
}

func (m *monitoringService) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/sessions", m.list)
	// The dashboard requests this path before an operator selects a session.
	mux.HandleFunc("GET /admin/sessions/{$}", func(w http.ResponseWriter, _ *http.Request) {
		writeMonitoringJSON(w, struct{}{}, nil)
	})
	mux.HandleFunc("GET /admin/sessions/{id}", m.detail)
	mux.HandleFunc("GET /admin/session-summary", m.summary)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !bearerAuthorized(r, m.token) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func monitoringTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	if milliseconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		at := time.UnixMilli(milliseconds).UTC()
		if at.Year() < 1678 || at.Year() > 2261 {
			return time.Time{}, errors.New("time is out of range")
		}
		return at, nil
	}
	at, err := time.Parse(time.RFC3339, value)
	if err == nil && (at.Year() < 1678 || at.Year() > 2261) {
		err = errors.New("time is out of range")
	}
	return at, err
}

func monitoringRange(q url.Values) (since, until time.Time, err error) {
	since, err = monitoringTime(q.Get("since"))
	if err != nil {
		return since, until, err
	}
	until, err = monitoringTime(q.Get("until"))
	if err == nil && !since.IsZero() && !until.IsZero() && since.After(until) {
		err = errors.New("since follows until")
	}
	return since, until, err
}

func queryInt(q url.Values, key string, fallback, min, max int) (int, error) {
	value := q.Get(key)
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < min || n > max {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return n, nil
}

func (m *monitoringService) list(w http.ResponseWriter, r *http.Request) {
	q, queryErr := url.ParseQuery(r.URL.RawQuery)
	since, until, rangeErr := monitoringRange(q)
	limit, limitErr := queryInt(q, "limit", 50, 1, 200)
	offset, offsetErr := queryInt(q, "offset", 0, 0, 1_000_000_000)
	sort := q.Get("sort")
	switch sort {
	case "":
		sort = "last_activity"
	case "started", "last_activity", "first_input", "total_tokens", "title", "key_id":
	default:
		http.Error(w, "Invalid sort field", http.StatusBadRequest)
		return
	}
	desc := true
	var descErr error
	if q.Has("desc") {
		desc, descErr = strconv.ParseBool(q.Get("desc"))
	}
	if errors.Join(queryErr, rangeErr, limitErr, offsetErr, descErr) != nil {
		http.Error(w, "Invalid session query", http.StatusBadRequest)
		return
	}
	page, err := m.store.List(history.ListOptions{
		KeyID: q.Get("key_id"), Group: q.Get("group"), Model: q.Get("model"), Search: q.Get("search"),
		Sort: sort, Desc: desc, Limit: limit, Offset: offset, Since: since, Until: until,
	})
	writeMonitoringJSON(w, page, err)
}

func (m *monitoringService) detail(w http.ResponseWriter, r *http.Request) {
	session, err := m.store.Detail(r.PathValue("id"))
	if err == nil && session == nil {
		http.NotFound(w, r)
		return
	}
	writeMonitoringJSON(w, session, err)
}

func (m *monitoringService) summary(w http.ResponseWriter, r *http.Request) {
	q, queryErr := url.ParseQuery(r.URL.RawQuery)
	since, until, rangeErr := monitoringRange(q)
	threshold, thresholdErr := queryInt(q, "threshold", 20000, 1, 1_000_000_000)
	if errors.Join(queryErr, rangeErr, thresholdErr) != nil {
		http.Error(w, "Invalid session summary query", http.StatusBadRequest)
		return
	}
	summary, err := m.store.Summary(history.SummaryOptions{
		Since: since, Until: until, KeyID: q.Get("key_id"), Group: q.Get("group"),
		Model: q.Get("model"), Threshold: uint64(threshold),
	})
	writeMonitoringJSON(w, summary, err)
}

func writeMonitoringJSON(w http.ResponseWriter, value any, err error) {
	if err != nil {
		http.Error(w, "Session monitoring unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
