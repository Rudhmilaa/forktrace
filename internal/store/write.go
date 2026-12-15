package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"forktrace/internal/event"
	"forktrace/internal/id"
	"forktrace/internal/workflow"
)

// CreateJob inserts the job as pending, three pending steps in workflow order,
// and a job_created event, in one transaction.
func (s *Store) CreateJob(ctx context.Context, job Job) error {
	if job.ID == "" {
		return errors.New("job id is required")
	}
	created := orNow(job.CreatedAt)
	updated := job.UpdatedAt
	if updated.IsZero() {
		updated = created
	}
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return err
	}
	defer tx.rollback()

	_, err = tx.conn.ExecContext(ctx, `
		INSERT INTO jobs (id, status, workflow, input_key, crash_after, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		job.ID,
		workflow.JobPending,
		job.Workflow,
		job.InputKey,
		job.CrashAfter,
		stamp(created),
		stamp(updated),
	)
	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}
	for _, name := range workflow.Steps {
		order, ok := workflow.StepOrder(string(name))
		if !ok {
			return fmt.Errorf("unknown step %s", name)
		}
		_, err = tx.conn.ExecContext(ctx, `
			INSERT INTO steps (
				job_id, name, step_order, status, attempt_id, attempt_number, worker_id,
				fencing_token, lease_expires_at, artifact_key, result_hash, adopted, updated_at
			) VALUES (?, ?, ?, ?, '', 0, '', 0, NULL, '', '', 0, ?)`,
			job.ID, string(name), order, workflow.StepPending, stamp(updated),
		)
		if err != nil {
			return fmt.Errorf("insert step %s: %w", name, err)
		}
	}
	if err := insertEvent(ctx, tx.conn, event.Event{
		JobID:     job.ID,
		Type:      event.JobCreated,
		Source:    event.SourceAPI,
		Payload:   event.MustPayload(event.JobCreatedPayload{Workflow: job.Workflow, InputKey: job.InputKey, CrashAfter: job.CrashAfter}),
		CreatedAt: stamp(created),
	}); err != nil {
		return err
	}
	return tx.commit(ctx)
}

// Claim leases one step when it is pending, or leased and expired, and every
// earlier step is succeeded. jobID may be empty. now is the caller's clock,
// not time.Now() inside SQL. Lost races return (Claim{}, false, nil).
func (s *Store) Claim(ctx context.Context, jobID, step, workerID string, ttl time.Duration, now time.Time) (Claim, bool, error) {
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return Claim{}, false, err
	}
	defer tx.rollback()
	claim, ok, err := claimStep(ctx, tx.conn, jobID, step, workerID, ttl, now)
	if err != nil || !ok {
		return Claim{}, false, err
	}
	if err := tx.commit(ctx); err != nil {
		return Claim{}, false, err
	}
	return claim, true, nil
}

// ClaimNext is Claim for the oldest claimable step. jobID empty searches all jobs.
func (s *Store) ClaimNext(ctx context.Context, workerID string, ttl time.Duration, now time.Time, jobID string) (Claim, bool, error) {
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return Claim{}, false, err
	}
	defer tx.rollback()
	foundJob, foundStep, ok, err := selectNextClaim(ctx, tx.conn, jobID, now)
	if err != nil || !ok {
		return Claim{}, false, err
	}
	claim, ok, err := claimStep(ctx, tx.conn, foundJob, foundStep, workerID, ttl, now)
	if err != nil || !ok {
		return Claim{}, false, err
	}
	if err := tx.commit(ctx); err != nil {
		return Claim{}, false, err
	}
	return claim, true, nil
}

func selectNextClaim(ctx context.Context, conn *sql.Conn, jobID string, now time.Time) (string, string, bool, error) {
	var foundJob, foundStep string
	err := conn.QueryRowContext(ctx, `
		SELECT steps.job_id, steps.name
		FROM steps
		JOIN jobs ON jobs.id = steps.job_id
		WHERE jobs.status IN (?, ?)
			AND (? = '' OR steps.job_id = ?)
			AND (
				steps.status = ?
				OR (steps.status = ? AND steps.lease_expires_at <= ?)
			)
			AND NOT EXISTS (
				SELECT 1 FROM steps AS prev
				WHERE prev.job_id = steps.job_id
					AND prev.step_order < steps.step_order
					AND prev.status != ?
			)
		ORDER BY jobs.created_at ASC, steps.step_order ASC
		LIMIT 1`,
		workflow.JobPending,
		workflow.JobRunning,
		jobID,
		jobID,
		workflow.StepPending,
		workflow.StepLeased,
		stamp(now),
		workflow.StepSucceeded,
	).Scan(&foundJob, &foundStep)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return foundJob, foundStep, true, nil
}

func claimStep(ctx context.Context, conn *sql.Conn, jobID, step, workerID string, ttl time.Duration, now time.Time) (Claim, bool, error) {
	var jobStatus string
	err := conn.QueryRowContext(ctx, `SELECT status FROM jobs WHERE id = ?`, jobID).Scan(&jobStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return Claim{}, false, ErrNotFound
	}
	if err != nil {
		return Claim{}, false, err
	}
	cur, err := loadStep(ctx, conn, jobID, step)
	if errors.Is(err, sql.ErrNoRows) {
		return Claim{}, false, ErrNotFound
	}
	if err != nil {
		return Claim{}, false, err
	}
	nowText := stamp(now)
	var blocked int
	if err := conn.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM steps
		WHERE job_id = ? AND step_order < ? AND status != ?`,
		jobID, cur.StepOrder, workflow.StepSucceeded,
	).Scan(&blocked); err != nil {
		return Claim{}, false, err
	}
	if !stepClaimable(jobStatus, cur, nowText, blocked) {
		return Claim{}, false, nil
	}

	attemptID := id.New("att")
	leaseText := stamp(now.Add(ttl))
	res, err := conn.ExecContext(ctx, `
		UPDATE steps
		SET status = ?,
			attempt_id = ?,
			attempt_number = attempt_number + 1,
			worker_id = ?,
			fencing_token = fencing_token + 1,
			lease_expires_at = ?,
			updated_at = ?
		WHERE job_id = ?
			AND name = ?
			AND fencing_token = ?
			AND (
				status = ?
				OR (status = ? AND lease_expires_at <= ?)
			)
			AND EXISTS (
				SELECT 1 FROM jobs
				WHERE jobs.id = steps.job_id
					AND jobs.status IN (?, ?)
			)
			AND NOT EXISTS (
				SELECT 1 FROM steps AS prev
				WHERE prev.job_id = steps.job_id
					AND prev.step_order < steps.step_order
					AND prev.status != ?
			)`,
		workflow.StepLeased,
		attemptID,
		workerID,
		leaseText,
		nowText,
		jobID,
		step,
		cur.FencingToken,
		workflow.StepPending,
		workflow.StepLeased,
		nowText,
		workflow.JobPending,
		workflow.JobRunning,
		workflow.StepSucceeded,
	)
	if err != nil {
		return Claim{}, false, err
	}
	n, err := rowsAffected(res)
	if err != nil {
		return Claim{}, false, err
	}
	if n == 0 {
		return Claim{}, false, nil
	}

	var supersedes string
	previousExpired := false
	if cur.Status == workflow.StepLeased {
		supersedes = cur.AttemptID
		previousExpired = true
		if cur.AttemptID != "" {
			if _, err := conn.ExecContext(ctx, `
				UPDATE attempts SET outcome = ?, ended_at = ? WHERE id = ?`,
				outcomeSuperseded, nowText, cur.AttemptID,
			); err != nil {
				return Claim{}, false, err
			}
		}
	}

	updated, err := loadStep(ctx, conn, jobID, step)
	if err != nil {
		return Claim{}, false, err
	}
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO attempts (
			id, job_id, step, attempt_number, worker_id, fencing_token, started_at, ended_at, outcome
		) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)`,
		updated.AttemptID,
		jobID,
		step,
		updated.AttemptNumber,
		workerID,
		updated.FencingToken,
		nowText,
		outcomeLeased,
	); err != nil {
		return Claim{}, false, fmt.Errorf("insert attempt: %w", err)
	}

	if _, err := conn.ExecContext(ctx, `
		UPDATE jobs SET status = ?, updated_at = ? WHERE id = ? AND status = ?`,
		workflow.JobRunning, nowText, jobID, workflow.JobPending,
	); err != nil {
		return Claim{}, false, err
	}

	leaseOut := leaseText
	if updated.LeaseExpiresAt != nil {
		leaseOut = stamp(*updated.LeaseExpiresAt)
	}
	if err := insertEvent(ctx, conn, event.Event{
		JobID:          jobID,
		Type:           event.StepLeased,
		Step:           step,
		AttemptID:      updated.AttemptID,
		AttemptNumber:  updated.AttemptNumber,
		WorkerID:       workerID,
		FencingToken:   updated.FencingToken,
		LeaseExpiresAt: leaseOut,
		Source:         event.SourceWorker,
		Payload: event.MustPayload(event.StepLeasedPayload{
			SupersedesAttemptID:  supersedes,
			PreviousLeaseExpired: previousExpired,
			TTLMs:                ttl.Milliseconds(),
		}),
		CreatedAt: nowText,
	}); err != nil {
		return Claim{}, false, err
	}

	expires, err := workflow.ParseTime(leaseOut)
	if err != nil {
		return Claim{}, false, err
	}
	return Claim{
		JobID:                jobID,
		Step:                 step,
		AttemptID:            updated.AttemptID,
		AttemptNumber:        updated.AttemptNumber,
		FencingToken:         updated.FencingToken,
		LeaseExpiresAt:       expires,
		WorkerID:             workerID,
		SupersedesAttemptID:  supersedes,
		PreviousLeaseExpired: previousExpired,
	}, true, nil
}

func stepClaimable(jobStatus string, step Step, nowText string, earlierBlocked int) bool {
	if jobStatus != workflow.JobPending && jobStatus != workflow.JobRunning {
		return false
	}
	if earlierBlocked > 0 {
		return false
	}
	if step.Status == workflow.StepPending {
		return true
	}
	if step.Status == workflow.StepLeased && step.LeaseExpiresAt != nil && stamp(*step.LeaseExpiresAt) <= nowText {
		return true
	}
	return false
}

func loadStep(ctx context.Context, conn *sql.Conn, jobID, step string) (Step, error) {
	row := conn.QueryRowContext(ctx, `
		SELECT job_id, name, step_order, status, attempt_id, attempt_number, worker_id,
			fencing_token, lease_expires_at, artifact_key, result_hash, adopted, updated_at
		FROM steps
		WHERE job_id = ? AND name = ?`, jobID, step)
	return scanStep(row)
}

// Ack commits the step only when status is leased, the fencing token and
// attempt id match, and lease_expires_at > now. The manifest ack also writes
// job_completed in the same transaction. A lost CAS returns Won=false and
// changes nothing.
func (s *Store) Ack(ctx context.Context, in AckInput, now time.Time) (AckResult, error) {
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return AckResult{}, err
	}
	defer tx.rollback()
	nowText := stamp(now)
	res, err := tx.conn.ExecContext(ctx, `
		UPDATE steps
		SET status = ?,
			artifact_key = ?,
			result_hash = ?,
			adopted = ?,
			lease_expires_at = NULL,
			updated_at = ?
		WHERE job_id = ?
			AND name = ?
			AND status = ?
			AND fencing_token = ?
			AND attempt_id = ?
			AND lease_expires_at > ?`,
		workflow.StepSucceeded,
		in.ArtifactKey,
		in.ResultHash,
		bit(in.Adopted),
		nowText,
		in.JobID,
		in.Step,
		workflow.StepLeased,
		in.FencingToken,
		in.AttemptID,
		nowText,
	)
	if err != nil {
		return AckResult{}, err
	}
	n, err := rowsAffected(res)
	if err != nil {
		return AckResult{}, err
	}
	if n == 0 {
		return AckResult{Won: false}, nil
	}
	if _, err := tx.conn.ExecContext(ctx, `
		UPDATE attempts SET outcome = ?, ended_at = ? WHERE id = ?`,
		outcomeSucceeded, nowText, in.AttemptID,
	); err != nil {
		return AckResult{}, err
	}
	cur, err := loadStep(ctx, tx.conn, in.JobID, in.Step)
	if err != nil {
		return AckResult{}, err
	}
	if err := insertEvent(ctx, tx.conn, event.Event{
		JobID:         in.JobID,
		Type:          event.StepCompleted,
		Step:          in.Step,
		AttemptID:     in.AttemptID,
		AttemptNumber: cur.AttemptNumber,
		WorkerID:      in.WorkerID,
		FencingToken:  in.FencingToken,
		ArtifactKey:   in.ArtifactKey,
		ResultHash:    in.ResultHash,
		Source:        event.SourceWorker,
		Payload:       event.MustPayload(event.StepCompletedPayload{Adopted: in.Adopted}),
		CreatedAt:     nowText,
	}); err != nil {
		return AckResult{}, err
	}
	completed := false
	if in.Step == string(workflow.StepManifest) {
		if _, err := tx.conn.ExecContext(ctx, `
			UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?`,
			workflow.JobCompleted, nowText, in.JobID,
		); err != nil {
			return AckResult{}, err
		}
		if err := insertEvent(ctx, tx.conn, event.Event{
			JobID:     in.JobID,
			Type:      event.JobCompleted,
			Source:    event.SourceWorker,
			Payload:   []byte("{}"),
			CreatedAt: nowText,
		}); err != nil {
			return AckResult{}, err
		}
		completed = true
	}
	if err := tx.commit(ctx); err != nil {
		return AckResult{}, err
	}
	return AckResult{Won: true, JobCompleted: completed}, nil
}

// RejectAck appends ack_rejected and does not update steps or jobs.
func (s *Store) RejectAck(ctx context.Context, in AckInput, now time.Time) error {
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return err
	}
	defer tx.rollback()
	var attemptNumber int
	_ = tx.conn.QueryRowContext(ctx, `SELECT attempt_number FROM attempts WHERE id = ?`, in.AttemptID).Scan(&attemptNumber)
	if err := insertEvent(ctx, tx.conn, event.Event{
		JobID:         in.JobID,
		Type:          event.AckRejected,
		Step:          in.Step,
		AttemptID:     in.AttemptID,
		AttemptNumber: attemptNumber,
		WorkerID:      in.WorkerID,
		FencingToken:  in.FencingToken,
		ArtifactKey:   in.ArtifactKey,
		ResultHash:    in.ResultHash,
		Source:        event.SourceWorker,
		Payload: event.MustPayload(event.AckRejectedPayload{
			PresentedToken: in.FencingToken,
			Reason:         event.AckRejectReason,
		}),
		CreatedAt: stamp(now),
	}); err != nil {
		return err
	}
	return tx.commit(ctx)
}

// FailStep is the reported-failure transition. It compare-and-sets the fencing
// token. Below workflow.MaxAttempts the step returns to pending. At the cap
// the step and the job become failed.
func (s *Store) FailStep(ctx context.Context, jobID, step, workerID, attemptID string, token int64, reason string, now time.Time) (bool, error) {
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return false, err
	}
	defer tx.rollback()
	cur, err := loadStep(ctx, tx.conn, jobID, step)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if cur.Status != workflow.StepLeased || cur.FencingToken != token || cur.AttemptID != attemptID {
		return false, nil
	}
	terminal := cur.AttemptNumber >= workflow.MaxAttempts
	next := workflow.StepPending
	if terminal {
		next = workflow.StepFailed
	}
	nowText := stamp(now)
	res, err := tx.conn.ExecContext(ctx, `
		UPDATE steps
		SET status = ?,
			lease_expires_at = NULL,
			updated_at = ?
		WHERE job_id = ?
			AND name = ?
			AND status = ?
			AND fencing_token = ?
			AND attempt_id = ?`,
		next,
		nowText,
		jobID,
		step,
		workflow.StepLeased,
		token,
		attemptID,
	)
	if err != nil {
		return false, err
	}
	n, err := rowsAffected(res)
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil
	}
	if _, err := tx.conn.ExecContext(ctx, `
		UPDATE attempts SET outcome = ?, ended_at = ? WHERE id = ?`,
		outcomeFailed, nowText, attemptID,
	); err != nil {
		return false, err
	}
	if terminal {
		if _, err := tx.conn.ExecContext(ctx, `
			UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?`,
			workflow.JobFailed, nowText, jobID,
		); err != nil {
			return false, err
		}
	}
	if err := insertEvent(ctx, tx.conn, event.Event{
		JobID:         jobID,
		Type:          event.StepFailed,
		Step:          step,
		AttemptID:     attemptID,
		AttemptNumber: cur.AttemptNumber,
		WorkerID:      workerID,
		FencingToken:  token,
		Source:        event.SourceWorker,
		Payload:       event.MustPayload(event.StepFailedPayload{Reason: reason, Terminal: terminal}),
		CreatedAt:     nowText,
	}); err != nil {
		return false, err
	}
	if err := tx.commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// RecordWorkerExit appends worker_exited and does not update steps.
func (s *Store) RecordWorkerExit(ctx context.Context, in WorkerExit) error {
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return err
	}
	defer tx.rollback()
	var existing int
	if err := tx.conn.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM events
		WHERE job_id = ? AND type = ? AND worker_id = ? AND step = ? AND attempt_id = ?`,
		in.JobID, string(event.WorkerExited), in.WorkerID, in.Step, in.AttemptID,
	).Scan(&existing); err != nil {
		return err
	}
	if existing > 0 {
		return nil
	}
	at := orNow(in.At)
	if err := insertEvent(ctx, tx.conn, event.Event{
		JobID:         in.JobID,
		Type:          event.WorkerExited,
		Step:          in.Step,
		AttemptID:     in.AttemptID,
		AttemptNumber: in.AttemptNumber,
		WorkerID:      in.WorkerID,
		FencingToken:  in.FencingToken,
		ArtifactKey:   in.ArtifactKey,
		ResultHash:    in.ObservedHash,
		Source:        event.SourceController,
		Payload: event.MustPayload(event.WorkerExitedPayload{
			ExitCode:        in.ExitCode,
			ArtifactPresent: in.ArtifactPresent,
			ObservedHash:    in.ObservedHash,
		}),
		CreatedAt: stamp(at),
	}); err != nil {
		return err
	}
	return tx.commit(ctx)
}

// SaveFork writes forks, fork_runs, and fork_events only. It must not insert
// into events or update steps.
func (s *Store) SaveFork(ctx context.Context, rec ForkRecord) error {
	if rec.ID == "" {
		return errors.New("fork id is required")
	}
	created := orNow(rec.CreatedAt)
	tx, err := s.beginImmediate(ctx)
	if err != nil {
		return err
	}
	defer tx.rollback()
	if _, err := tx.conn.ExecContext(ctx, `
		INSERT INTO forks (id, job_id, after_seq, seed, created_at, simulated)
		VALUES (?, ?, ?, ?, ?, 1)`,
		rec.ID, rec.JobID, rec.AfterSeq, int64(rec.Seed), stamp(created),
	); err != nil {
		return fmt.Errorf("insert fork: %w", err)
	}
	for _, run := range rec.Runs {
		runID := run.ID
		if runID == "" {
			runID = id.New("run")
		}
		if _, err := tx.conn.ExecContext(ctx, `
			INSERT INTO fork_runs (id, fork_id, policy, elapsed_ms, attempts, succeeded, simulated)
			VALUES (?, ?, ?, ?, ?, ?, 1)`,
			runID, rec.ID, run.Policy, run.ElapsedMs, run.Attempts, bit(run.Succeeded),
		); err != nil {
			return fmt.Errorf("insert fork run: %w", err)
		}
		for _, ev := range run.Events {
			if _, err := tx.conn.ExecContext(ctx, `
				INSERT INTO fork_events (
					fork_id, run_id, seq, type, attempt_number, step, start_ms, backoff_ms, simulated, payload_json
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, '{}')`,
				rec.ID, runID, ev.Seq, ev.Type, ev.AttemptNumber, ev.Step, ev.StartMs, ev.BackoffMs,
			); err != nil {
				return fmt.Errorf("insert fork event: %w", err)
			}
		}
	}
	return tx.commit(ctx)
}
