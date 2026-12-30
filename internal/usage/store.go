// Package usage persists usage measurements and enforces consumption budgets.
package usage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/state"
)

type Subject struct {
	UserID   string `json:"user_id"`
	KeyID    string `json:"key_id"`
	BudgetID string `json:"budget_id"`
}

type Request struct {
	ID      string
	Subject Subject
	Model   string
	Service string
	Started time.Time
	Units   []string
}

type Measurement struct {
	Outcome  string             `json:"outcome"`
	Units    map[string]float64 `json:"units"`
	Gaps     []string           `json:"gaps"`
	Revision int64              `json:"revision"`
}

type Limit struct {
	ID       string  `json:"id"`
	UserID   string  `json:"user_id,omitempty"`
	BudgetID string  `json:"budget_id,omitempty"`
	Model    string  `json:"model,omitempty"`
	Service  string  `json:"service,omitempty"`
	Unit     string  `json:"unit"`
	Period   string  `json:"period"`
	Maximum  float64 `json:"limit"`
}

type Balance struct {
	Limit
	Used        float64    `json:"used"`
	Remaining   float64    `json:"remaining"`
	Utilization *float64   `json:"utilization_percent"`
	ResetsAt    *time.Time `json:"resets_at"`
}

type Exceeded struct {
	Balance
	Limits []Balance `json:"limits"`
}

func (e *Exceeded) Error() string { return fmt.Sprintf("usage limit exceeded: %s", e.ID) }

func (e *Exceeded) RetryAfter(now time.Time) time.Duration {
	var retry time.Duration
	for _, limit := range e.Limits {
		if limit.ResetsAt == nil {
			return 0
		}
		retry = max(retry, limit.ResetsAt.Sub(now))
	}
	return retry
}

type Store struct {
	db       *state.Store
	location *time.Location
	cfg      config.UsageConfig

	cacheMu sync.Mutex
	cache   map[cacheKey]cachedBalances
}

type cacheKey struct {
	UserID, BudgetID, Model, Service string
}

type cachedBalances struct {
	validThrough time.Time
	balances     []Balance
}

type reader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

const scopeColumns = `subject_kind,subject_id,model,service,unit,period`

var periods = []string{"hourly", "daily", "weekly", "monthly", "lifetime"}

func Open(ctx context.Context, db *state.Store, cfg config.UsageConfig) (*Store, error) {
	if cfg == (config.UsageConfig{}) {
		cfg = config.DefaultUsageConfig()
	}
	location, err := cfg.Location()
	if err != nil {
		return nil, err
	}
	err = db.Init(ctx, "schema-budgets-v1",
		`CREATE TABLE IF NOT EXISTS mag_usage_limits (
			id TEXT UNIQUE NOT NULL, subject_kind TEXT NOT NULL, subject_id TEXT NOT NULL, model TEXT NOT NULL,
			service TEXT NOT NULL, unit TEXT NOT NULL, period TEXT NOT NULL, maximum DOUBLE PRECISION NOT NULL,
			PRIMARY KEY (subject_kind,subject_id,model,service,unit,period))`,
		`CREATE TABLE IF NOT EXISTS mag_usage_records (
			id TEXT PRIMARY KEY, user_id TEXT NOT NULL, key_id TEXT NOT NULL, budget_id TEXT NOT NULL,
			model TEXT NOT NULL, service TEXT NOT NULL, started_ns BIGINT NOT NULL, data BYTEA NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS mag_usage_records_user ON mag_usage_records(user_id,started_ns)`,
		`CREATE INDEX IF NOT EXISTS mag_usage_records_key ON mag_usage_records(key_id,started_ns)`,
		`CREATE INDEX IF NOT EXISTS mag_usage_records_budget ON mag_usage_records(budget_id,started_ns)`,
		`CREATE TABLE IF NOT EXISTS mag_budget_totals (
			subject_kind TEXT NOT NULL, subject_id TEXT NOT NULL, model TEXT NOT NULL, service TEXT NOT NULL,
			unit TEXT NOT NULL, period TEXT NOT NULL, zone TEXT NOT NULL, start_ns BIGINT NOT NULL,
			amount DOUBLE PRECISION NOT NULL, PRIMARY KEY (subject_kind,subject_id,model,service,unit,period,zone,start_ns))`,
		`CREATE TABLE IF NOT EXISTS mag_usage_jobs (
			id TEXT PRIMARY KEY, user_id TEXT NOT NULL, key_id TEXT NOT NULL, budget_id TEXT NOT NULL,
			model TEXT NOT NULL, service TEXT NOT NULL, started_ns BIGINT NOT NULL, status TEXT NOT NULL,
			expires_ns BIGINT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS mag_usage_legacy_metrics (series TEXT PRIMARY KEY, data TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS mag_usage_legacy_jobs (service TEXT NOT NULL, owner_id TEXT NOT NULL, key_id TEXT NOT NULL, state TEXT NOT NULL, units TEXT NOT NULL, missing TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS mag_usage_legacy_jobs_key ON mag_usage_legacy_jobs(key_id)`,
		`CREATE INDEX IF NOT EXISTS mag_usage_jobs_user ON mag_usage_jobs(user_id,status,service)`,
		`CREATE INDEX IF NOT EXISTS mag_usage_jobs_budget ON mag_usage_jobs(budget_id,status,service)`,
		`CREATE TABLE IF NOT EXISTS mag_usage_calendar (id INTEGER PRIMARY KEY, zone TEXT NOT NULL)`)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, cfg: cfg, location: location, cache: make(map[cacheKey]cachedBalances)}
	if err := s.initializeCalendar(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) bind(query string) string { return state.Bind(s.db.Postgres, query) }

func NewID() string {
	var random [16]byte
	rand.Read(random[:])
	return hex.EncodeToString(random[:])
}

func (s *Store) transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.db.Postgres {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(5062983,2)`); err != nil {
			return err
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func ValidPeriod(period string) bool { return slices.Contains(periods, period) }

func PeriodBounds(now time.Time, loc *time.Location, period string) (time.Time, time.Time) {
	t := now.In(loc)
	y, m, d := t.Date()
	date := func(y int, m time.Month, d int) time.Time { return midnight(y, m, d, loc) }
	switch period {
	case "hourly":
		start := t.Add(-time.Duration(t.Minute())*time.Minute - time.Duration(t.Second())*time.Second - time.Duration(t.Nanosecond()))
		// During a partial-hour offset change the zone transition itself is
		// a boundary. This also distinguishes the two repeated fall-back hours.
		zStart, zEnd := t.ZoneBounds()
		end := start.Add(time.Hour)
		if !zStart.IsZero() && zStart.After(start) {
			start = zStart
		}
		if !zEnd.IsZero() && zEnd.Before(end) {
			end = zEnd
		}
		return start, end
	case "daily":
		return date(y, m, d), date(y, m, d+1)
	case "weekly":
		monday := d - (int(t.Weekday())+6)%7
		return date(y, m, monday), date(y, m, monday+7)
	case "monthly":
		return date(y, m, 1), date(y, m+1, 1)
	default:
		return time.Time{}, time.Time{}
	}
}

// midnight resolves local dates whose midnight is skipped or repeated.
func midnight(year int, month time.Month, day int, loc *time.Location) time.Time {
	target := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
	t := time.Date(year, month, day, 0, 0, 0, 0, loc)
	start, end := t.ZoneBounds()
	if !start.IsZero() {
		_, before := start.Add(-time.Nanosecond).Zone()
		candidate := target.Add(-time.Duration(before) * time.Second).In(loc)
		if candidate.Before(start) && !candidate.Before(start.Add(-48*time.Hour)) {
			y, m, d := candidate.Date()
			if time.Date(y, m, d, candidate.Hour(), candidate.Minute(), candidate.Second(), 0, time.UTC).Equal(target) {
				return candidate
			}
		}
	}
	y, m, d := t.Date()
	wall := time.Date(y, m, d, t.Hour(), t.Minute(), t.Second(), 0, time.UTC)
	if wall.Before(target) && !end.IsZero() {
		return end
	}
	if wall.After(target) && !start.IsZero() {
		return start
	}
	return t
}

func (l Limit) validate() error {
	if (l.UserID == "") == (l.BudgetID == "") || (l.Model != "" && l.Service != "") {
		return errors.New("select exactly one user or key and at most one model or service")
	}
	if l.Maximum < 0 || math.IsNaN(l.Maximum) || math.IsInf(l.Maximum, 0) {
		return errors.New("limit must be a nonnegative finite number")
	}
	switch l.Unit {
	case "concurrent_jobs":
		if l.Period != "current" || l.Model != "" || l.Maximum != math.Trunc(l.Maximum) {
			return errors.New("concurrent job limits require an integer limit, no model and no calendar period")
		}
		return nil
	case "total", "total_uncached", "input", "input_uncached", "output", "texts", "audio_seconds", "documents",
		"pages", "jobs", "generated_seconds", "requests", "input_bytes", "output_bytes", "total_bytes":
		if ValidPeriod(l.Period) {
			return nil
		}
		return errors.New("invalid calendar period")
	default:
		return fmt.Errorf("unknown usage unit %q", l.Unit)
	}
}

func (s *Store) Set(ctx context.Context, l Limit) (Limit, error) {
	if l.Unit == "concurrent_jobs" && l.Period == "" {
		l.Period = "current"
	}
	if err := l.validate(); err != nil {
		return Limit{}, err
	}
	kind, id := l.identity()
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, s.bind(`INSERT INTO mag_usage_limits(id,`+scopeColumns+`,maximum)
			VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(`+scopeColumns+`) DO UPDATE SET maximum=excluded.maximum RETURNING id`),
			NewID(), kind, id, l.Model, l.Service, l.Unit, l.Period, l.Maximum).Scan(&l.ID)
	})
	clear(s.cache)
	return l, err
}

func (l Limit) identity() (string, string) {
	if l.UserID != "" {
		return "user", l.UserID
	}
	return "budget", l.BudgetID
}

func (s *Store) Remove(ctx context.Context, id string) error {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.bind(`DELETE FROM mag_usage_limits WHERE id=?`), id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err == nil && n == 0 {
			return errors.New("limit not found")
		}
		return err
	})
	clear(s.cache)
	return err
}

func (s *Store) readLimits(ctx context.Context, db reader, subject Subject) ([]Limit, error) {
	where := ""
	var args []any
	var clauses []string
	if subject.UserID != "" {
		clauses = append(clauses, "(subject_kind='user' AND subject_id=?)")
		args = append(args, subject.UserID)
	}
	if subject.BudgetID != "" {
		clauses = append(clauses, "(subject_kind='budget' AND subject_id=?)")
		args = append(args, subject.BudgetID)
	}
	if len(clauses) != 0 {
		where = " WHERE " + strings.Join(clauses, " OR ")
	}
	rows, err := db.QueryContext(ctx, s.bind(`SELECT id,`+scopeColumns+`,maximum FROM mag_usage_limits`+where+
		` ORDER BY subject_kind,subject_id,model,service,unit,period`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Limit{}
	for rows.Next() {
		var l Limit
		var kind, id string
		if err := rows.Scan(&l.ID, &kind, &id, &l.Model, &l.Service, &l.Unit, &l.Period, &l.Maximum); err != nil {
			return nil, err
		}
		if kind == "user" {
			l.UserID = id
		} else {
			l.BudgetID = id
		}
		result = append(result, l)
	}
	return result, rows.Err()
}

func (l Limit) matches(r Request) bool {
	return (l.UserID == "" || l.UserID == r.Subject.UserID) &&
		(l.BudgetID == "" || l.BudgetID == r.Subject.BudgetID) &&
		(l.Model == "" || l.Model == r.Model) && (l.Service == "" || l.Service == r.Service)
}

func (s *Store) Check(ctx context.Context, r Request) error {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	now := time.Now()
	key := cacheKey{r.Subject.UserID, r.Subject.BudgetID, r.Model, r.Service}
	cached, ok := s.cache[key]
	if !ok || !now.Before(cached.validThrough) {
		limits, err := s.readLimits(ctx, s.db.DB, r.Subject)
		if err != nil {
			return err
		}
		cached = cachedBalances{validThrough: now.Add(s.cfg.CacheTTL)}
		for _, limit := range limits {
			if limit.Unit == "concurrent_jobs" || !limit.matches(r) {
				continue
			}
			b, err := s.balance(ctx, s.db.DB, limit, now)
			if err != nil {
				return err
			}
			if b.ResetsAt != nil && b.ResetsAt.Before(cached.validThrough) {
				cached.validThrough = *b.ResetsAt
			}
			cached.balances = append(cached.balances, b)
		}
		if len(s.cache) >= 4096 {
			clear(s.cache)
		}
		s.cache[key] = cached
	}
	var exceeded []Balance
	for _, b := range cached.balances {
		if (r.Units == nil || slices.Contains(r.Units, b.Unit)) && b.Used >= b.Maximum {
			exceeded = append(exceeded, b)
		}
	}
	return limitError(exceeded)
}

func limitError(exceeded []Balance) error {
	if len(exceeded) == 0 {
		return nil
	}
	return &Exceeded{Balance: exceeded[0], Limits: exceeded}
}

func (b *Balance) setUsed(used float64) {
	b.Used = used
	b.Remaining = max(0, b.Maximum-used)
	if b.Maximum > 0 {
		percentage := 100 * (used / b.Maximum)
		b.Utilization = &percentage
	}
}

func startNS(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func (s *Store) calendarZone(ctx context.Context, db reader) (string, error) {
	var zone string
	err := db.QueryRowContext(ctx, `SELECT zone FROM mag_usage_calendar WHERE id=1`).Scan(&zone)
	return zone, err
}

func (s *Store) balance(ctx context.Context, db reader, l Limit, now time.Time) (Balance, error) {
	b := Balance{Limit: l}
	kind, id := l.identity()
	var amount float64
	if l.Unit == "concurrent_jobs" {
		count, err := s.countJobs(ctx, db, l, now)
		b.setUsed(float64(count))
		return b, err
	}
	start, end := PeriodBounds(now, s.location, l.Period)
	if !end.IsZero() {
		b.ResetsAt = &end
	}
	zone := ""
	if l.Period != "lifetime" {
		zone = s.cfg.Timezone
		canonical, err := s.calendarZone(ctx, db)
		if err != nil {
			return b, err
		}
		if canonical != zone {
			amount, err := s.sumRecords(ctx, db, l, start, end)
			b.setUsed(amount)
			return b, err
		}
	}
	err := db.QueryRowContext(ctx, s.bind(`SELECT amount FROM mag_budget_totals WHERE
		subject_kind=? AND subject_id=? AND model=? AND service=? AND unit=? AND period=? AND zone=? AND start_ns=?`),
		kind, id, l.Model, l.Service, l.Unit, l.Period, zone, startNS(start)).Scan(&amount)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	b.setUsed(amount)
	return b, err
}

func (s *Store) sumRecords(ctx context.Context, db reader, l Limit, start, end time.Time) (float64, error) {
	column := "user_id"
	if l.UserID == "" {
		column = "budget_id"
	}
	_, id := l.identity()
	rows, err := db.QueryContext(ctx, s.bind(`SELECT data FROM mag_usage_records WHERE `+column+
		`=? AND started_ns>=? AND started_ns<? AND (?='' OR model=?) AND (?='' OR service=?)`),
		id, start.UnixNano(), end.UnixNano(), l.Model, l.Model, l.Service, l.Service)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var sum float64
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return 0, err
		}
		var m Measurement
		if err := json.Unmarshal(data, &m); err != nil {
			return 0, err
		}
		sum += m.Units[l.Unit]
	}
	return sum, rows.Err()
}

func (s *Store) Record(ctx context.Context, r Request, update Measurement) error {
	if r.ID == "" || r.Subject.UserID == "" || r.Subject.KeyID == "" || r.Subject.BudgetID == "" || r.Started.IsZero() {
		return errors.New("usage measurement requires a request identity and start time")
	}
	for unit, n := range update.Units {
		if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
			return fmt.Errorf("invalid %s measurement", unit)
		}
	}
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	now := time.Now()
	delta := make(map[string]float64)
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		old, err := s.currentMeasurement(ctx, tx, r)
		if err != nil {
			return err
		}
		if update.Revision < old.Revision {
			return nil
		}
		if old.Units == nil {
			old.Units = make(map[string]float64)
		}
		for unit, n := range update.Units {
			if previous, present := old.Units[unit]; !present || n > previous {
				old.Units[unit] = n
				if n > previous {
					delta[unit] = n - previous
				}
			}
		}
		if update.Gaps != nil {
			old.Gaps = update.Gaps
		}
		if update.Outcome != "" {
			old.Outcome = update.Outcome
		}
		old.Revision = update.Revision
		data, err := json.Marshal(old)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, s.bind(`INSERT INTO mag_usage_records(id,user_id,key_id,budget_id,model,service,started_ns,data)
			VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data`),
			r.ID, r.Subject.UserID, r.Subject.KeyID, r.Subject.BudgetID, r.Model, r.Service, r.Started.UnixNano(), data)
		if err != nil || len(delta) == 0 {
			return err
		}
		return s.addTotals(ctx, tx, r, delta)
	})
	if err != nil {
		// The driver may lose the commit acknowledgement after the database commits.
		clear(s.cache)
		return err
	}
	for key, entry := range s.cache {
		if !now.Before(entry.validThrough) {
			delete(s.cache, key)
			continue
		}
		for i := range entry.balances {
			b := &entry.balances[i]
			if !b.Limit.matches(r) || b.periodMismatch(s.location, r.Started) {
				continue
			}
			b.setUsed(b.Used + delta[b.Unit])
		}
	}
	return nil
}

func (b Balance) periodMismatch(loc *time.Location, started time.Time) bool {
	if b.ResetsAt == nil {
		return false
	}
	_, end := PeriodBounds(started, loc, b.Period)
	return !b.ResetsAt.Equal(end)
}

func (s *Store) currentMeasurement(ctx context.Context, tx *sql.Tx, r Request) (Measurement, error) {
	var data []byte
	var subject Subject
	var model, service string
	var started int64
	err := tx.QueryRowContext(ctx, s.bind(`SELECT user_id,key_id,budget_id,model,service,started_ns,data FROM mag_usage_records WHERE id=?`), r.ID).
		Scan(&subject.UserID, &subject.KeyID, &subject.BudgetID, &model, &service, &started, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return Measurement{}, nil
	}
	if err != nil {
		return Measurement{}, err
	}
	if subject != r.Subject || model != r.Model || service != r.Service || started != r.Started.UnixNano() {
		return Measurement{}, errors.New("usage request attribution cannot change")
	}
	var m Measurement
	err = json.Unmarshal(data, &m)
	return m, err
}

func (s *Store) addTotals(ctx context.Context, tx *sql.Tx, r Request, delta map[string]float64) error {
	zone, err := s.calendarZone(ctx, tx)
	if err != nil {
		return err
	}
	loc := s.location
	if zone != s.cfg.Timezone {
		loc, err = time.LoadLocation(zone)
		if err != nil {
			return err
		}
	}
	var dimensions [][2]string
	dimensions = append(dimensions, [2]string{})
	if r.Model != "" {
		dimensions = append(dimensions, [2]string{r.Model, ""})
	}
	if r.Service != "" {
		dimensions = append(dimensions, [2]string{"", r.Service})
	}
	var entries []string
	var args []any
	for _, period := range periods {
		start, _ := PeriodBounds(r.Started, loc, period)
		periodZone := zone
		if period == "lifetime" {
			periodZone = ""
		}
		for _, subject := range [][2]string{{"user", r.Subject.UserID}, {"budget", r.Subject.BudgetID}} {
			for _, dims := range dimensions {
				for unit, n := range delta {
					entries = append(entries, "(?,?,?,?,?,?,?,?,?)")
					args = append(args, subject[0], subject[1], dims[0], dims[1], unit, period, periodZone, startNS(start), n)
				}
			}
		}
	}
	_, err = tx.ExecContext(ctx, s.bind(`INSERT INTO mag_budget_totals(`+scopeColumns+`,zone,start_ns,amount) VALUES `+
		strings.Join(entries, ",")+` ON CONFLICT(`+scopeColumns+`,zone,start_ns) DO UPDATE SET amount=mag_budget_totals.amount+excluded.amount`), args...)
	return err
}
