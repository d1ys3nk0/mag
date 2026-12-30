package usage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const activeJobs = `(status='running' OR (status='uncertain' AND expires_ns>?))`

func (s *Store) UncertainJobTimeout() time.Duration { return s.cfg.UncertainJobTimeout }

func (s *Store) countJobs(ctx context.Context, db reader, limit Limit, now time.Time) (int64, error) {
	column := "user_id"
	if limit.UserID == "" {
		column = "budget_id"
	}
	_, id := limit.identity()
	var count int64
	err := db.QueryRowContext(ctx, s.bind(`SELECT COUNT(*) FROM mag_usage_jobs WHERE `+column+
		`=? AND (?='' OR service=?) AND `+activeJobs), id, limit.Service, limit.Service, now.UnixNano()).Scan(&count)
	return count, err
}

// Reserve checks all current job caps and creates an uncertain reservation in
// one transaction. Running and uncertain jobs count against the same caps.
func (s *Store) Reserve(ctx context.Context, r Request) error {
	if r.ID == "" || r.Subject.UserID == "" || r.Subject.KeyID == "" || r.Subject.BudgetID == "" || r.Service == "" || r.Started.IsZero() {
		return errors.New("job reservation requires a request identity, service and start time")
	}
	return s.transaction(ctx, func(tx *sql.Tx) error {
		now := time.Now()
		limits, err := s.readLimits(ctx, tx, r.Subject)
		if err != nil {
			return err
		}
		var exceeded []Balance
		for _, l := range limits {
			if l.Unit != "concurrent_jobs" || !l.matches(r) {
				continue
			}
			b, err := s.balance(ctx, tx, l, now)
			if err != nil {
				return err
			}
			if b.Used >= b.Maximum {
				exceeded = append(exceeded, b)
			}
		}
		if err := limitError(exceeded); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, s.bind(`INSERT INTO mag_usage_jobs(id,user_id,key_id,budget_id,model,service,started_ns,status,expires_ns)
			VALUES(?,?,?,?,?,?,?,'uncertain',?)`), r.ID, r.Subject.UserID, r.Subject.KeyID, r.Subject.BudgetID, r.Model, r.Service,
			r.Started.UnixNano(), now.Add(s.cfg.UncertainJobTimeout).UnixNano())
		return err
	})
}

// UpdateJob confirms a live reservation or releases it after a terminal observation.
// Observations cannot reactivate a terminal, manually released or expired slot.
func (s *Store) UpdateJob(ctx context.Context, id, status string) error {
	switch status {
	case "uncertain", "running", "terminal", "released":
	default:
		return fmt.Errorf("unknown job status %q", status)
	}
	return s.transaction(ctx, func(tx *sql.Tx) error {
		var previous string
		var expires int64
		err := tx.QueryRowContext(ctx, s.bind(`SELECT status,expires_ns FROM mag_usage_jobs WHERE id=?`), id).Scan(&previous, &expires)
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New("job reservation not found")
		}
		if err != nil {
			return err
		}
		if previous == "terminal" || previous == "released" || status == previous {
			return nil
		}
		if status == "uncertain" {
			return nil
		}
		if status == "running" && expires <= time.Now().UnixNano() {
			return nil
		}
		_, err = tx.ExecContext(ctx, s.bind(`UPDATE mag_usage_jobs SET status=? WHERE id=?`), status, id)
		return err
	})
}

func (s *Store) Job(ctx context.Context, id string) (Request, error) {
	var r Request
	var started int64
	r.ID = id
	err := s.db.DB.QueryRowContext(ctx, s.bind(`SELECT user_id,key_id,budget_id,model,service,started_ns FROM mag_usage_jobs WHERE id=?`), id).
		Scan(&r.Subject.UserID, &r.Subject.KeyID, &r.Subject.BudgetID, &r.Model, &r.Service, &started)
	if err != nil {
		return Request{}, err
	}
	r.Started = time.Unix(0, started).UTC()
	return r, nil
}

type ActiveJob struct {
	ID        string     `json:"id"`
	Service   string     `json:"service"`
	KeyID     string     `json:"key_id"`
	Status    string     `json:"status"`
	StartedAt *time.Time `json:"started_at"`
	ExpiresAt *time.Time `json:"expires_at"`
}

func (s *Store) activeJobs(ctx context.Context, subject Subject, now time.Time) ([]ActiveJob, error) {
	where := "user_id=?"
	args := []any{subject.UserID}
	if subject.KeyID != "" {
		where += " AND key_id=?"
		args = append(args, subject.KeyID)
	}
	args = append(args, now.UnixNano())
	rows, err := s.db.DB.QueryContext(ctx, s.bind(`SELECT id,service,key_id,status,started_ns,expires_ns FROM mag_usage_jobs WHERE `+
		strings.Join([]string{where, activeJobs}, " AND ")+` ORDER BY started_ns,id`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := []ActiveJob{}
	for rows.Next() {
		var j ActiveJob
		var started, expires int64
		if err := rows.Scan(&j.ID, &j.Service, &j.KeyID, &j.Status, &started, &expires); err != nil {
			return nil, err
		}
		if started != 0 {
			at := time.Unix(0, started).UTC()
			j.StartedAt = &at
		}
		if j.Status == "uncertain" {
			until := time.Unix(0, expires).UTC()
			j.ExpiresAt = &until
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}
