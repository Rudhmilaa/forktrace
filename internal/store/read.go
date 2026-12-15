package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"forktrace/internal/event"
	"forktrace/internal/workflow"
)

func (s *Store) GetJob(ctx context.Context, jobID string) (Job, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, jobID)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, err
	}
	return job, nil
}

func (s *Store) ListSteps(ctx context.Context, jobID string) ([]Step, error) {
	if _, err := s.GetJob(ctx, jobID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT job_id, name, step_order, status, attempt_id, attempt_number, worker_id,
			fencing_token, lease_expires_at, artifact_key, result_hash, adopted, updated_at
		FROM steps
		WHERE job_id = ?
		ORDER BY step_order ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Step{}
	for rows.Next() {
		step, err := scanStep(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, step)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ListAttempts(ctx context.Context, jobID, step string) ([]Attempt, error) {
	if _, err := s.GetJob(ctx, jobID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, job_id, step, attempt_number, worker_id, fencing_token, started_at, ended_at, outcome
		FROM attempts
		WHERE job_id = ? AND step = ?
		ORDER BY attempt_number ASC, started_at ASC, id ASC`, jobID, step)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Attempt{}
	for rows.Next() {
		attempt, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ListEvents(ctx context.Context, jobID string) ([]event.Event, error) {
	if _, err := s.GetJob(ctx, jobID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT seq, job_id, type, step, attempt_id, attempt_number, worker_id, fencing_token,
			lease_expires_at, artifact_key, result_hash, source, payload_json, created_at
		FROM events
		WHERE job_id = ?
		ORDER BY seq ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []event.Event{}
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// LatestRunningJob returns the newest job whose status is pending or running.
func (s *Store) LatestRunningJob(ctx context.Context) (Job, bool, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+jobColumns+`
		FROM jobs
		WHERE status IN (?, ?)
		ORDER BY created_at DESC, rowid DESC
		LIMIT 1`, workflow.JobPending, workflow.JobRunning)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	return job, true, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(sc rowScanner) (Job, error) {
	var job Job
	var created, updated string
	if err := sc.Scan(&job.ID, &job.Status, &job.Workflow, &job.InputKey, &job.CrashAfter, &created, &updated); err != nil {
		return Job{}, err
	}
	var err error
	if job.CreatedAt, err = workflow.ParseTime(created); err != nil {
		return Job{}, fmt.Errorf("parse created_at: %w", err)
	}
	if job.UpdatedAt, err = workflow.ParseTime(updated); err != nil {
		return Job{}, fmt.Errorf("parse updated_at: %w", err)
	}
	return job, nil
}

func scanStep(sc rowScanner) (Step, error) {
	var step Step
	var lease sql.NullString
	var adopted int
	var updated string
	if err := sc.Scan(
		&step.JobID,
		&step.Name,
		&step.StepOrder,
		&step.Status,
		&step.AttemptID,
		&step.AttemptNumber,
		&step.WorkerID,
		&step.FencingToken,
		&lease,
		&step.ArtifactKey,
		&step.ResultHash,
		&adopted,
		&updated,
	); err != nil {
		return Step{}, err
	}
	step.Adopted = adopted != 0
	var err error
	if step.UpdatedAt, err = workflow.ParseTime(updated); err != nil {
		return Step{}, fmt.Errorf("parse step updated_at: %w", err)
	}
	if lease.Valid && lease.String != "" {
		t, err := workflow.ParseTime(lease.String)
		if err != nil {
			return Step{}, fmt.Errorf("parse lease_expires_at: %w", err)
		}
		step.LeaseExpiresAt = &t
	}
	return step, nil
}

func scanAttempt(sc rowScanner) (Attempt, error) {
	var attempt Attempt
	var started string
	var ended sql.NullString
	if err := sc.Scan(
		&attempt.ID,
		&attempt.JobID,
		&attempt.Step,
		&attempt.Number,
		&attempt.WorkerID,
		&attempt.FencingToken,
		&started,
		&ended,
		&attempt.Outcome,
	); err != nil {
		return Attempt{}, err
	}
	var err error
	if attempt.StartedAt, err = workflow.ParseTime(started); err != nil {
		return Attempt{}, fmt.Errorf("parse started_at: %w", err)
	}
	if ended.Valid && ended.String != "" {
		t, err := workflow.ParseTime(ended.String)
		if err != nil {
			return Attempt{}, fmt.Errorf("parse ended_at: %w", err)
		}
		attempt.EndedAt = &t
	}
	return attempt, nil
}

func scanEvent(sc rowScanner) (event.Event, error) {
	var ev event.Event
	var typ, source, payload string
	if err := sc.Scan(
		&ev.Seq,
		&ev.JobID,
		&typ,
		&ev.Step,
		&ev.AttemptID,
		&ev.AttemptNumber,
		&ev.WorkerID,
		&ev.FencingToken,
		&ev.LeaseExpiresAt,
		&ev.ArtifactKey,
		&ev.ResultHash,
		&source,
		&payload,
		&ev.CreatedAt,
	); err != nil {
		return event.Event{}, err
	}
	ev.Type = event.Type(typ)
	ev.Source = event.Source(source)
	if payload == "" {
		payload = "{}"
	}
	ev.Payload = []byte(payload)
	return ev, nil
}
