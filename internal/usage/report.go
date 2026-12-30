package usage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type Summary struct {
	Requests uint64              `json:"requests"`
	Outcomes map[string]uint64   `json:"outcomes"`
	Units    map[string]float64  `json:"units"`
	Gaps     map[string]uint64   `json:"gaps"`
	Models   map[string]*Summary `json:"models,omitempty"`
	Services map[string]*Summary `json:"services,omitempty"`
}

type Historical struct {
	Metrics *Summary `json:"gateway_metrics,omitempty"`
	Jobs    *Summary `json:"terminal_service_jobs,omitempty"`
}

type Report struct {
	Period        string               `json:"period"`
	Timezone      string               `json:"timezone"`
	StartsAt      *time.Time           `json:"starts_at"`
	EndsAt        *time.Time           `json:"ends_at"`
	LastActive    *time.Time           `json:"last_active"`
	KeyLastActive map[string]time.Time `json:"key_last_active,omitempty"`
	Usage         *Summary             `json:"usage"`
	RotationUsage *Summary             `json:"rotation_usage,omitempty"`
	Limits        []Balance            `json:"limits"`
	ActiveJobs    []ActiveJob          `json:"active_jobs"`
	Historical    *Historical          `json:"historical_lifetime,omitempty"`
}

func newSummary() *Summary {
	return &Summary{Outcomes: map[string]uint64{"success": 0, "denied": 0, "error": 0, "canceled": 0},
		Units: map[string]float64{}, Gaps: map[string]uint64{}}
}

func (s *Summary) add(model, service, outcome string, requests uint64, units map[string]float64, gaps map[string]uint64) {
	s.Requests += requests
	if outcome != "" {
		s.Outcomes[outcome] += requests
	}
	for unit, n := range units {
		s.Units[unit] += n
	}
	for gap, n := range gaps {
		s.Gaps[gap] += n
	}
	if model != "" {
		if s.Models == nil {
			s.Models = make(map[string]*Summary)
		}
		if s.Models[model] == nil {
			s.Models[model] = newSummary()
		}
		s.Models[model].add("", "", outcome, requests, units, gaps)
	}
	if service != "" {
		if s.Services == nil {
			s.Services = make(map[string]*Summary)
		}
		if s.Services[service] == nil {
			s.Services[service] = newSummary()
		}
		s.Services[service].add("", "", outcome, requests, units, gaps)
	}
}

func (s *Store) Balances(ctx context.Context, subject Subject, now time.Time) ([]Balance, error) {
	limits, err := s.readLimits(ctx, s.db.DB, subject)
	if err != nil {
		return nil, err
	}
	result := make([]Balance, 0, len(limits))
	for _, limit := range limits {
		b, err := s.balance(ctx, s.db.DB, limit, now)
		if err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	return result, nil
}

func (s *Store) Report(ctx context.Context, subject Subject, period string, now time.Time, historicalKeys []string) (Report, error) {
	if !ValidPeriod(period) {
		return Report{}, fmt.Errorf("invalid usage period %q", period)
	}
	if subject.UserID == "" {
		return Report{}, errors.New("usage report requires a user")
	}
	r := Report{Period: period, Timezone: s.cfg.Timezone, KeyLastActive: make(map[string]time.Time)}
	start, end := PeriodBounds(now, s.location, period)
	if !start.IsZero() {
		r.StartsAt, r.EndsAt = &start, &end
	}
	column, id := "user_id", subject.UserID
	if subject.KeyID != "" {
		column, id = "key_id", subject.KeyID
	}
	var err error
	r.Usage, err = s.summarize(ctx, column, id, start, end)
	if err != nil {
		return Report{}, err
	}
	if subject.BudgetID != "" {
		r.RotationUsage, err = s.summarize(ctx, "budget_id", subject.BudgetID, start, end)
		if err != nil {
			return Report{}, err
		}
	}
	if err := s.lastActivity(ctx, &r, column, id); err != nil {
		return Report{}, err
	}
	r.Limits, err = s.Balances(ctx, subject, now)
	if err != nil {
		return Report{}, err
	}
	r.ActiveJobs, err = s.activeJobs(ctx, subject, now)
	if err != nil {
		return Report{}, err
	}
	if period == "lifetime" {
		r.Historical, err = s.historical(ctx, subject, historicalKeys)
	}
	return r, err
}

func (s *Store) summarize(ctx context.Context, column, id string, start, end time.Time) (*Summary, error) {
	query := `SELECT model,service,data FROM mag_usage_records WHERE ` + column + `=?`
	args := []any{id}
	if !start.IsZero() {
		query += ` AND started_ns>=? AND started_ns<?`
		args = append(args, start.UnixNano(), end.UnixNano())
	}
	rows, err := s.db.DB.QueryContext(ctx, s.bind(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := newSummary()
	for rows.Next() {
		var model, service string
		var data []byte
		if err := rows.Scan(&model, &service, &data); err != nil {
			return nil, err
		}
		var m Measurement
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, err
		}
		gaps := make(map[string]uint64)
		for _, gap := range m.Gaps {
			gaps[gap] = 1
		}
		result.add(model, service, m.Outcome, 1, m.Units, gaps)
	}
	return result, rows.Err()
}

func (s *Store) lastActivity(ctx context.Context, r *Report, column, id string) error {
	rows, err := s.db.DB.QueryContext(ctx, s.bind(`SELECT key_id,MAX(started_ns) FROM mag_usage_records WHERE `+
		column+`=? GROUP BY key_id`), id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var started int64
		if err := rows.Scan(&key, &started); err != nil {
			return err
		}
		t := time.Unix(0, started).UTC()
		r.KeyLastActive[key] = t
		if r.LastActive == nil || t.After(*r.LastActive) {
			r.LastActive = &t
		}
	}
	return rows.Err()
}

// Snapshot the previous ledgers at activation. Their coverage differs from
// request accounting and some old service events overlap the job ledger.
func (s *Store) initializeCalendar(ctx context.Context) error {
	_, err := s.calendarZone(ctx, s.db.DB)
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return s.transaction(ctx, func(tx *sql.Tx) error {
		var id int
		err := tx.QueryRowContext(ctx, s.bind(`INSERT INTO mag_usage_calendar(id,zone) VALUES(1,?)
			ON CONFLICT(id) DO NOTHING RETURNING id`), s.cfg.Timezone).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, legacy := range []struct{ marker, copy string }{
			{"schema-usage-v1", `INSERT INTO mag_usage_legacy_metrics(series,data) SELECT series,data FROM mag_usage_totals WHERE kind='key'`},
			{"schema-jobs-v1", `INSERT INTO mag_usage_legacy_jobs(service,owner_id,key_id,state,units,missing)
				SELECT service,owner_id,key_id,state,units,missing FROM mag_jobs WHERE state<>''`},
		} {
			var exists bool
			err := tx.QueryRowContext(ctx, s.bind(`SELECT EXISTS (SELECT 1 FROM mag_state WHERE namespace='' AND item_key=?)`),
				legacy.marker).Scan(&exists)
			if err != nil {
				return err
			}
			if exists {
				if _, err := tx.ExecContext(ctx, legacy.copy); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Store) historical(ctx context.Context, subject Subject, keys []string) (*Historical, error) {
	keyIDs := make(map[string]bool)
	for _, id := range keys {
		keyIDs[id] = true
	}
	matches := func(owner, key string) bool {
		if subject.KeyID != "" {
			return subject.KeyID == key
		}
		return subject.UserID == owner || (owner == "" && keyIDs[key])
	}
	metrics, err := s.historicalMetrics(ctx, matches)
	if err != nil {
		return nil, err
	}
	jobs, err := s.historicalJobs(ctx, matches)
	if err != nil {
		return nil, err
	}
	if metrics.Requests == 0 && jobs.Requests == 0 {
		return nil, nil
	}
	report := &Historical{}
	if metrics.Requests > 0 {
		report.Metrics = metrics
	}
	if jobs.Requests > 0 {
		report.Jobs = jobs
	}
	return report, nil
}

func (s *Store) historicalMetrics(ctx context.Context, matches func(string, string) bool) (*Summary, error) {
	rows, err := s.db.DB.QueryContext(ctx, `SELECT series,data FROM mag_usage_legacy_metrics`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := newSummary()
	for rows.Next() {
		var labels, data []byte
		if err := rows.Scan(&labels, &data); err != nil {
			return nil, err
		}
		var series struct {
			Owner, KeyID, Model, ServiceName, Outcome string
			Connection                                bool
		}
		if err := json.Unmarshal(labels, &series); err != nil {
			return nil, err
		}
		if series.Connection || !matches(series.Owner, series.KeyID) {
			continue
		}
		var m struct {
			Requests, Missing uint64
			Tokens            map[string]float64
			Consumption       map[string]float64
			Unknown           map[string]uint64
		}
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, err
		}
		if m.Unknown == nil {
			m.Unknown = make(map[string]uint64)
		}
		if m.Missing > 0 {
			m.Unknown["usage"] = m.Missing
		}
		if m.Tokens == nil {
			m.Tokens = make(map[string]float64)
		}
		for unit, amount := range m.Consumption {
			m.Tokens[unit] += amount
		}
		result.add(series.Model, series.ServiceName, series.Outcome, m.Requests, m.Tokens, m.Unknown)
	}
	return result, rows.Err()
}

func (s *Store) historicalJobs(ctx context.Context, matches func(string, string) bool) (*Summary, error) {
	query := `SELECT service,owner_id,key_id,state,units,missing FROM mag_usage_legacy_jobs`
	var migrated bool
	if err := s.db.DB.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mag_state
		WHERE namespace='' AND item_key='schema-job-usage-legacy-running-v1')`).Scan(&migrated); err != nil {
		return nil, err
	}
	if migrated {
		query += ` UNION ALL SELECT j.service,j.owner_id,j.key_id,j.state,j.units,j.missing
			FROM mag_job_usage u JOIN mag_jobs j USING (group_name,service,origin,id)
			WHERE u.usage_id LIKE 'legacy-%' AND j.state<>''`
	}
	rows, err := s.db.DB.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := newSummary()
	for rows.Next() {
		var service, owner, key, status string
		var units, missing []byte
		if err := rows.Scan(&service, &owner, &key, &status, &units, &missing); err != nil {
			return nil, err
		}
		if !matches(owner, key) {
			continue
		}
		var values map[string]float64
		var unknown []string
		if err := json.Unmarshal(units, &values); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(missing, &unknown); err != nil {
			return nil, err
		}
		gaps := make(map[string]uint64)
		for _, gap := range unknown {
			gaps[gap] = 1
		}
		result.add("", service, status, 1, values, gaps)
	}
	return result, rows.Err()
}
