package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	_ "modernc.org/sqlite"
)

type job struct {
	group, service, origin, id, owner, key string
}

func openJobs(dir string) (*sql.DB, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "native-jobs.sqlite")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	chmodErr := f.Chmod(0600)
	if err := errors.Join(chmodErr, f.Close()); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`
		PRAGMA busy_timeout=5000;
		CREATE TABLE IF NOT EXISTS jobs (
			group_name TEXT NOT NULL, service TEXT NOT NULL, origin TEXT NOT NULL,
			id TEXT NOT NULL, owner_id TEXT NOT NULL, key_id TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT '', next_poll INTEGER NOT NULL DEFAULT 0,
			gap INTEGER NOT NULL DEFAULT 0, units TEXT NOT NULL DEFAULT '{}', missing TEXT NOT NULL DEFAULT '[]',
			PRIMARY KEY (group_name, service, origin, id), UNIQUE (origin, id)
		);
		CREATE INDEX IF NOT EXISTS jobs_pending ON jobs (next_poll) WHERE state = '';
		CREATE TABLE IF NOT EXISTS files (
			origin TEXT NOT NULL, id TEXT NOT NULL, job_id TEXT NOT NULL,
			PRIMARY KEY (origin, id)
		);
		CREATE TABLE IF NOT EXISTS submitting (
			id INTEGER PRIMARY KEY, group_name TEXT NOT NULL, service TEXT NOT NULL,
			owner_id TEXT NOT NULL, key_id TEXT NOT NULL, since INTEGER NOT NULL
		);
	`); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func (p *Proxy) checkOwner(ctx context.Context, j job, file string) (bool, error) {
	query := `SELECT j.owner_id FROM jobs j WHERE j.group_name=? AND j.service=? AND j.origin=? AND j.id=?`
	args := []any{j.group, j.service, j.origin, j.id}
	if file != "" {
		query = `SELECT j.owner_id FROM jobs j JOIN files f ON j.origin=f.origin AND j.id=f.job_id
			WHERE j.group_name=? AND j.service=? AND j.origin=? AND f.id=? AND (?='' OR j.id=?)`
		args = []any{j.group, j.service, j.origin, file, j.id, j.id}
	}
	var owner string
	err := p.db.QueryRowContext(ctx, query, args...).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return owner == j.owner, err
}

func (p *Proxy) startSubmission(ctx context.Context, j job) (int64, error) {
	result, err := p.db.ExecContext(ctx, `INSERT INTO submitting (group_name,service,owner_id,key_id,since)
		VALUES (?,?,?,?,?)`, j.group, j.service, j.owner, j.key, time.Now().Unix())
	if err != nil {
		return 0, err
	}
	return result.LastInsertId()
}

func (p *Proxy) metadataTransaction(ctx context.Context, j job, m metadata, submission int64) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if submission != 0 {
		// An existing upstream ID may belong to another group or caller. Never replace its binding.
		if _, err := tx.ExecContext(ctx, `INSERT INTO jobs (group_name,service,origin,id,owner_id,key_id) VALUES (?,?,?,?,?,?)`,
			j.group, j.service, j.origin, j.id, j.owner, j.key); err != nil {
			return fmt.Errorf("register upstream job: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM submitting WHERE id=?`, submission); err != nil {
			return err
		}
	}
	for _, file := range m.files {
		result, err := tx.ExecContext(ctx, `INSERT INTO files (origin,id,job_id) VALUES (?,?,?)
			ON CONFLICT (origin,id) DO UPDATE SET job_id=excluded.job_id WHERE files.job_id=excluded.job_id`, j.origin, file, j.id)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count != 1 {
			return errors.New("upstream file ID is already bound to another job")
		}
	}
	units, err := json.Marshal(m.units)
	if err != nil {
		return err
	}
	missing, err := json.Marshal(m.missing)
	if err != nil {
		return err
	}
	// The guarded row update commits terminal state and its measurements together.
	result, err := tx.ExecContext(ctx, `UPDATE jobs SET state=?, units=?, missing=?, gap=0
		WHERE group_name=? AND service=? AND origin=? AND id=? AND state=''`,
		m.state, units, missing, j.group, j.service, j.origin, j.id)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if updated == 0 && m.state == "success" && len(m.units) != 0 {
		if err := fillTerminalMeasurements(ctx, tx, j, m); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// A later successful observation can resolve a missing measurement for the same
// job. Terminal state, attribution and already known measurements stay fixed.
func fillTerminalMeasurements(ctx context.Context, tx *sql.Tx, j job, m metadata) error {
	var unitsJSON, missingJSON []byte
	err := tx.QueryRowContext(ctx, `SELECT units,missing FROM jobs
		WHERE group_name=? AND service=? AND origin=? AND id=? AND state='success'`,
		j.group, j.service, j.origin, j.id).Scan(&unitsJSON, &missingJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var missing []string
	if err := json.Unmarshal(missingJSON, &missing); err != nil || len(missing) == 0 {
		return err
	}
	units := map[string]float64{}
	if err := json.Unmarshal(unitsJSON, &units); err != nil {
		return err
	}
	if units == nil {
		units = map[string]float64{}
	}
	remaining := missing[:0]
	for _, name := range missing {
		value, ok := m.units[name]
		if !ok || slices.Contains(m.missing, name) {
			remaining = append(remaining, name)
			continue
		}
		units[name] = value
	}
	if len(remaining) == len(missing) {
		return nil
	}
	unitsJSON, err = json.Marshal(units)
	if err != nil {
		return err
	}
	missingJSON, err = json.Marshal(remaining)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE jobs SET units=?, missing=?
		WHERE group_name=? AND service=? AND origin=? AND id=? AND state='success'`,
		unitsJSON, missingJSON, j.group, j.service, j.origin, j.id)
	return err
}

// CompletedUsage returns cumulative terminal ledger totals and outstanding accounting gaps.
func (p *Proxy) CompletedUsage(ctx context.Context) ([]Event, error) {
	if p.db == nil {
		return nil, nil
	}
	rows, err := p.db.QueryContext(ctx, `
		WITH terminal AS (
			SELECT group_name,service,owner_id,key_id,state,units,missing,1 AS amount FROM jobs WHERE state<>''
			UNION ALL
			SELECT group_name,service,owner_id,key_id,'unknown','{}','["terminal_outcome"]',COUNT(*) FROM jobs
				WHERE state='' AND gap<>0 GROUP BY group_name,service,owner_id,key_id
			UNION ALL
			SELECT group_name,service,owner_id,key_id,'unknown','{}','["submission_outcome"]',COUNT(*) FROM submitting
				WHERE since < ? GROUP BY group_name,service,owner_id,key_id
		)
		SELECT group_name,service,owner_id,key_id,state,units,missing,SUM(amount) FROM terminal
		GROUP BY group_name,service,owner_id,key_id,state,units,missing`, time.Now().Add(-time.Hour).Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type labels struct{ group, service, owner, key, outcome string }
	totals := map[labels]*Event{}
	for rows.Next() {
		var id labels
		var units, missing []byte
		var count float64
		if err := rows.Scan(&id.group, &id.service, &id.owner, &id.key, &id.outcome, &units, &missing, &count); err != nil {
			return nil, err
		}
		e := totals[id]
		if e == nil {
			e = &Event{Group: id.group, Service: id.service, OwnerID: id.owner, KeyID: id.key, Operation: "complete", Outcome: id.outcome,
				Units: map[string]float64{}, Missing: map[string]float64{}}
			totals[id] = e
		}
		var readings map[string]float64
		var unknown []string
		if err := json.Unmarshal(units, &readings); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(missing, &unknown); err != nil {
			return nil, err
		}
		for name, value := range readings {
			e.Units[name] += value * count
		}
		for _, name := range unknown {
			e.Missing[name] += count
		}
		e.Count += count
	}
	result := make([]Event, 0, len(totals))
	for _, e := range totals {
		result = append(result, *e)
	}
	return result, rows.Err()
}

// Run resumes pending jobs immediately and continues until ctx is cancelled.
func (p *Proxy) Run(ctx context.Context) {
	if p.db == nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		p.reconcile(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Proxy) pending(ctx context.Context) ([]job, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT group_name,service,origin,id,owner_id,key_id
		FROM jobs WHERE state='' AND next_poll<=? ORDER BY next_poll,group_name,service,id LIMIT 32`, time.Now().Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []job
	for rows.Next() {
		var j job
		if err := rows.Scan(&j.group, &j.service, &j.origin, &j.id, &j.owner, &j.key); err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}
