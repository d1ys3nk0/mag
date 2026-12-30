package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
)

// Keep the usage binding and outstanding delivery revision in the job ledger
// transaction so a process exit cannot lose confirmed job measurements.
func initJobUsage(db *state.Store) error {
	return db.Init(context.Background(), "schema-job-usage-v1", `CREATE TABLE IF NOT EXISTS mag_job_usage (
		group_name TEXT NOT NULL, service TEXT NOT NULL, origin TEXT NOT NULL, id TEXT NOT NULL,
		usage_id TEXT NOT NULL UNIQUE, revision BIGINT NOT NULL DEFAULT 0, delivered BIGINT NOT NULL DEFAULT 0,
		input_bytes BIGINT NOT NULL, output_bytes BIGINT NOT NULL, count_job BOOLEAN NOT NULL,
		PRIMARY KEY (group_name, service, origin, id)
	)`, `CREATE INDEX IF NOT EXISTS mag_job_usage_pending ON mag_job_usage (usage_id) WHERE revision > delivered`)
}

type jobUsage struct {
	id            string
	input, output int64
	countJob      bool
}

func (p *Proxy) stageJobUsage(ctx context.Context, tx *sql.Tx, j job) error {
	if p.usage == nil {
		return nil
	}
	if j.usage.id != "" {
		_, err := tx.ExecContext(ctx, p.bind(`INSERT INTO mag_job_usage
			(group_name, service, origin, id, usage_id, input_bytes, output_bytes, count_job)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`), j.group, j.service, j.origin, j.id,
			j.usage.id, j.usage.input, j.usage.output, j.usage.countJob)
		if err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, p.bind(`UPDATE mag_job_usage SET revision=revision+1
		WHERE group_name=? AND service=? AND origin=? AND id=?`), j.group, j.service, j.origin, j.id)
	return err
}

func (p *Proxy) syncJobUsage(ctx context.Context, j job) error {
	if p.usage == nil {
		return nil
	}
	var id, status string
	var input, output, revision int64
	var countJob bool
	var unitsJSON, missingJSON []byte
	err := p.db.QueryRowContext(ctx, p.bind(`SELECT u.usage_id, u.input_bytes, u.output_bytes, u.count_job,
			u.revision, j.state, j.units, j.missing
		FROM mag_job_usage u JOIN mag_jobs j USING (group_name, service, origin, id)
		WHERE u.group_name=? AND u.service=? AND u.origin=? AND u.id=? AND u.revision>u.delivered`),
		j.group, j.service, j.origin, j.id).Scan(&id, &input, &output, &countJob, &revision, &status, &unitsJSON, &missingJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	req, err := p.usage.Job(ctx, id)
	if err != nil {
		return err
	}
	units := serviceBytes(input, output)
	var measured map[string]float64
	var missing []string
	if err := json.Unmarshal(unitsJSON, &measured); err != nil {
		return err
	}
	if err := json.Unmarshal(missingJSON, &missing); err != nil {
		return err
	}
	if missing == nil {
		missing = []string{}
	}
	for name, value := range measured {
		units[name] = value
	}
	if countJob {
		units["jobs"] = 1
	}
	lifecycle, outcome := "terminal", status
	switch status {
	case "":
		lifecycle, outcome = "running", "success"
	case "failed":
		outcome = "error"
	case "cancelled":
		outcome = "canceled"
	}
	if err := p.usage.UpdateJob(ctx, id, lifecycle); err != nil {
		return err
	}
	if err := p.usage.Record(ctx, req, usage.Measurement{Outcome: outcome, Units: units, Gaps: missing, Revision: revision}); err != nil {
		return err
	}
	_, err = p.db.ExecContext(ctx, p.bind(`UPDATE mag_job_usage SET delivered=? WHERE usage_id=? AND delivered<?`), revision, id, revision)
	return err
}

func (p *Proxy) retryJobUsage(ctx context.Context) error {
	if p.usage == nil {
		return nil
	}
	rows, err := p.db.QueryContext(ctx, `SELECT group_name, service, origin, id FROM mag_job_usage
		WHERE revision>delivered ORDER BY usage_id LIMIT 32`)
	if err != nil {
		return err
	}
	var pending []job
	for rows.Next() {
		var j job
		if err := rows.Scan(&j.group, &j.service, &j.origin, &j.id); err != nil {
			_ = rows.Close()
			return err
		}
		pending = append(pending, j)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, j := range pending {
		if err := p.syncJobUsage(ctx, j); err != nil {
			slog.Warn("native job usage delivery failed", "group", j.group, "service", j.service)
		}
	}
	return nil
}

func serviceBytes(input, output int64) map[string]float64 {
	return map[string]float64{"requests": 1, "input_bytes": float64(input),
		"output_bytes": float64(output), "total_bytes": float64(input) + float64(output)}
}

func serviceUnits(adapter string) []string {
	units := []string{"requests", "input_bytes", "output_bytes", "total_bytes"}
	switch adapter {
	case "gliner":
		return append(units, "texts")
	case "mineru":
		return append(units, "documents", "pages")
	case "pyannote":
		return append(units, "audio_seconds")
	case "video":
		return append(units, "jobs", "generated_seconds")
	default:
		return units
	}
}

func recordServiceUsage(store *usage.Store, ctx context.Context, req usage.Request, e Event, issued bool) {
	if store == nil || req.ID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	units := map[string]float64{}
	if issued {
		units = serviceBytes(e.InputBytes, e.OutputBytes)
		for unit, count := range e.Units {
			units[unit] = count
		}
	}
	outcome := e.Outcome
	if outcome == "cancelled" {
		outcome = "canceled"
	}
	if err := store.Record(ctx, req, usage.Measurement{Outcome: outcome, Units: units, Gaps: e.Unknown}); err != nil {
		slog.Warn("native request usage could not be recorded", "group", e.Group, "service", e.Service)
	}
}
