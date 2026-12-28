package metrics

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/d1ys3nk0/mag/internal/contextusage"
	"github.com/d1ys3nk0/mag/internal/history"
)

type Identity struct {
	KeyID, Alias, Owner string
	Service             bool
}

type Session struct {
	Group, ChatID, Title string
	Context              *contextusage.Context
	Started              time.Time
}

type Event struct {
	Identity
	Model, Transport, Outcome string
	Connection                bool
	Usage                     map[string]uint64
	Duration, FirstToken      time.Duration
	Session                   *Session
}

type series struct {
	Identity
	Model, Transport, Outcome string
	Connection                bool
}

var thresholds = [...]float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300}

type histogram struct {
	Count   uint64
	Sum     float64
	Buckets [len(thresholds)]uint64
}

func (h *histogram) add(value float64) {
	h.Count++
	h.Sum += value
	for i, le := range thresholds {
		if value <= le {
			h.Buckets[i]++
		}
	}
}

func (h *histogram) merge(other histogram) {
	h.Count += other.Count
	h.Sum += other.Sum
	for i, n := range other.Buckets {
		h.Buckets[i] += n
	}
}

type totals struct {
	Requests, Missing    uint64
	Tokens               map[string]uint64
	Duration, FirstToken histogram
}

func (t *totals) merge(other totals) {
	t.Requests += other.Requests
	t.Missing += other.Missing
	if t.Tokens == nil {
		t.Tokens = make(map[string]uint64)
	}
	for kind, count := range other.Tokens {
		t.Tokens[kind] += count
	}
	t.Duration.merge(other.Duration)
	t.FirstToken.merge(other.FirstToken)
}

type record struct {
	Series series
	Totals totals
}

type Store struct {
	mu       sync.Mutex
	lock     *os.File
	dir      string
	values   map[series]totals
	failures uint64
	blocked  bool
	dirty    bool
}

func Open(dir string) (*Store, error) {
	lock, err := os.OpenFile(filepath.Join(dir, "metrics.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("usage statistics writer locked: %w", err)
	}
	store := &Store{dir: dir, lock: lock, values: make(map[series]totals)}
	raw, err := os.ReadFile(filepath.Join(dir, "usage-totals.json"))
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		lock.Close()
		return nil, err
	}
	var snapshot struct {
		Version int
		Records []record
	}
	if json.Unmarshal(raw, &snapshot) != nil || snapshot.Version != 1 {
		lock.Close()
		return nil, errors.New("invalid or unsupported usage totals")
	}
	for _, row := range snapshot.Records {
		if _, exists := store.values[row.Series]; exists {
			lock.Close()
			return nil, errors.New("duplicate usage totals")
		}
		store.values[row.Series] = row.Totals
	}
	return store, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocked = true
	var err error
	if s.dirty {
		err = s.save()
	}
	return errors.Join(err, s.lock.Close())
}

func (s *Store) Record(e Event) error {
	if e.KeyID == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.blocked {
		return errors.New("usage totals writer unavailable")
	}
	k := series{Identity: e.Identity, Model: e.Model, Transport: e.Transport, Outcome: e.Outcome, Connection: e.Connection}
	next := s.values[k]
	next.Requests++
	next.Tokens = maps.Clone(next.Tokens)
	if e.Usage == nil && !e.Connection {
		next.Missing++
	}
	if next.Tokens == nil && e.Usage != nil {
		next.Tokens = make(map[string]uint64)
	}
	for kind, count := range e.Usage {
		next.Tokens[kind] += count
	}
	if !e.Connection {
		next.Duration.add(e.Duration.Seconds())
	}
	if e.FirstToken > 0 {
		next.FirstToken.add(e.FirstToken.Seconds())
	}
	s.values[k] = next
	err := s.save()
	s.dirty = err != nil
	if s.dirty {
		s.failures++
	}
	return err
}

func (s *Store) save() error {
	snapshot := struct {
		Version int
		Records []record
	}{Version: 1, Records: make([]record, 0, len(s.values))}
	for k, v := range s.values {
		snapshot.Records = append(snapshot.Records, record{k, v})
	}
	f, err := os.CreateTemp(s.dir, ".usage-totals-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(snapshot)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := os.Rename(f.Name(), filepath.Join(s.dir, "usage-totals.json")); err != nil {
		return err
	}
	return dir.Sync()
}

func (s *Store) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.write(w)
}

func (s *Store) write(w io.Writer) {
	s.mu.Lock()
	values := maps.Clone(s.values)
	failures := s.failures
	s.mu.Unlock()
	owners := make(map[series]totals)
	var out strings.Builder
	for k, v := range values {
		writeTotals(&out, "mag_key_", k, v)
		if k.Owner != "" {
			k.KeyID, k.Alias = "", ""
			owner := owners[k]
			owner.merge(v)
			owners[k] = owner
		}
	}
	for k, v := range owners {
		writeTotals(&out, "mag_owner_", k, v)
	}
	for _, prefix := range []string{"mag_key_", "mag_owner_"} {
		for _, name := range []string{"requests_total", "usage_missing_total", "tokens_total", "websocket_connections_total"} {
			fmt.Fprintf(w, "# TYPE %s%s counter\n", prefix, name)
		}
		for _, name := range []string{"request_duration_seconds", "time_to_first_token_seconds"} {
			fmt.Fprintf(w, "# TYPE %s%s histogram\n", prefix, name)
		}
	}
	fmt.Fprintln(w, "# TYPE mag_usage_persistence_errors_total counter")
	sample(w, "mag_usage_persistence_errors_total", strconv.FormatUint(failures, 10), nil)
	_, _ = io.WriteString(w, out.String())
}

func writeTotals(w io.Writer, prefix string, k series, t totals) {
	kind := "direct"
	if k.Service {
		kind = "service"
	} else if k.Owner == "" {
		kind = "legacy"
	}
	labels := map[string]string{"identity": kind, "owner_id": k.Owner, "outcome": k.Outcome}
	if k.KeyID != "" {
		labels["key_id"], labels["key_alias"] = k.KeyID, k.Alias
	}
	if k.Connection {
		sample(w, prefix+"websocket_connections_total", strconv.FormatUint(t.Requests, 10), labels)
		return
	}
	labels["model"], labels["transport"] = k.Model, k.Transport
	sample(w, prefix+"requests_total", strconv.FormatUint(t.Requests, 10), labels)
	sample(w, prefix+"usage_missing_total", strconv.FormatUint(t.Missing, 10), labels)
	for kind, n := range t.Tokens {
		labels["token_kind"] = kind
		sample(w, prefix+"tokens_total", strconv.FormatUint(n, 10), labels)
	}
	delete(labels, "token_kind")
	writeHistogram(w, prefix+"request_duration_seconds", labels, t.Duration)
	writeHistogram(w, prefix+"time_to_first_token_seconds", labels, t.FirstToken)
}

func writeHistogram(w io.Writer, name string, labels map[string]string, h histogram) {
	for i, le := range thresholds {
		labels["le"] = strconv.FormatFloat(le, 'g', -1, 64)
		sample(w, name+"_bucket", strconv.FormatUint(h.Buckets[i], 10), labels)
	}
	labels["le"] = "+Inf"
	sample(w, name+"_bucket", strconv.FormatUint(h.Count, 10), labels)
	delete(labels, "le")
	sample(w, name+"_sum", strconv.FormatFloat(h.Sum, 'g', -1, 64), labels)
	sample(w, name+"_count", strconv.FormatUint(h.Count, 10), labels)
}

func sample(w io.Writer, name, value string, labels map[string]string) {
	fmt.Fprint(w, name)
	if len(labels) > 0 {
		fmt.Fprint(w, "{")
		for i, key := range slices.Sorted(maps.Keys(labels)) {
			if i > 0 {
				fmt.Fprint(w, ",")
			}
			escaped := strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"").Replace(labels[key])
			fmt.Fprintf(w, "%s=\"%s\"", key, escaped)
		}
		fmt.Fprint(w, "}")
	}
	fmt.Fprintf(w, " %s\n", value)
}

// WriteSessionMetrics exposes lifetime monitoring aggregates without chat labels.
func WriteSessionMetrics(w io.Writer, snapshot history.Snapshot, failures uint64) {
	for _, name := range []string{"mag_key_sessions_total", "mag_key_unattributed_requests_total",
		"mag_key_unattributed_tokens_total", "mag_key_unattributed_usage_missing_total", "mag_session_persistence_errors_total"} {
		fmt.Fprintf(w, "# TYPE %s counter\n", name)
	}
	sample(w, "mag_session_persistence_errors_total", strconv.FormatUint(failures, 10), nil)
	for key, count := range snapshot.SessionsByKey {
		sample(w, "mag_key_sessions_total", strconv.FormatUint(count, 10),
			map[string]string{"key_id": key, "key_alias": snapshot.Keys[key]})
	}
	type dimension struct{ key, model string }
	anonymous := make(map[dimension]totals)
	for _, row := range snapshot.Aggregates {
		if row.Anonymous {
			d := dimension{row.KeyID, row.Model}
			total := anonymous[d]
			total.merge(totals{Requests: row.Requests, Missing: row.MissingUsage, Tokens: row.Usage})
			anonymous[d] = total
		}
	}
	for d, t := range anonymous {
		labels := map[string]string{"key_id": d.key, "key_alias": snapshot.Keys[d.key], "model": d.model}
		sample(w, "mag_key_unattributed_requests_total", strconv.FormatUint(t.Requests, 10), labels)
		sample(w, "mag_key_unattributed_usage_missing_total", strconv.FormatUint(t.Missing, 10), labels)
		for kind, count := range t.Tokens {
			labels["token_kind"] = strings.TrimSuffix(kind, "_tokens")
			sample(w, "mag_key_unattributed_tokens_total", strconv.FormatUint(count, 10), labels)
		}
	}
}
