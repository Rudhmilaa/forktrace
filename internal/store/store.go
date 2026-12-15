// Package store is the SQLite state machine.
//
// Contract: do not change exported names or SQL table names.
// Claim and Ack run in BEGIN IMMEDIATE. The conditional UPDATE and the event
// inserts commit together. Zero rows updated rolls the claim or ack back.
// A lost ack then calls RejectAck, which appends ack_rejected and does not
// change the step row. Lease expiry is the predicate
// status='leased' AND lease_expires_at <= now. There is no expired status.
// Timestamps use workflow.TimeLayout so TEXT comparison matches time order.
// SetMaxOpenConns(1) after open. Pragmas: journal_mode=WAL, synchronous=FULL,
// busy_timeout=5000, foreign_keys=ON.
package store

import (
	"context"
	"errors"
	"time"

	"forktrace/internal/event"
)

var (
	ErrNotImplemented = errors.New("not implemented")
	ErrNotFound       = errors.New("not found")
)

type Store struct{}

type Job struct {
	ID         string
	Status     string
	Workflow   string
	InputKey   string
	CrashAfter string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type Step struct {
	JobID          string
	Name           string
	StepOrder      int
	Status         string
	AttemptID      string
	AttemptNumber  int
	WorkerID       string
	FencingToken   int64
	LeaseExpiresAt *time.Time
	ArtifactKey    string
	ResultHash     string
	Adopted        bool
	UpdatedAt      time.Time
}

type Attempt struct {
	ID           string
	JobID        string
	Step         string
	Number       int
	WorkerID     string
	FencingToken int64
	StartedAt    time.Time
	EndedAt      *time.Time
	Outcome      string
}

// Claim is the winning lease. SupersedesAttemptID is set when this claim
// replaced an expired lease.
type Claim struct {
	JobID                string
	Step                 string
	AttemptID            string
	AttemptNumber        int
	FencingToken         int64
	LeaseExpiresAt       time.Time
	WorkerID             string
	SupersedesAttemptID  string
	PreviousLeaseExpired bool
}

type AckInput struct {
	JobID        string
	Step         string
	FencingToken int64
	AttemptID    string
	WorkerID     string
	ArtifactKey  string
	ResultHash   string
	Adopted      bool
}

type AckResult struct {
	Won          bool
	JobCompleted bool
}

type WorkerExit struct {
	JobID           string
	WorkerID        string
	Step            string
	AttemptID       string
	AttemptNumber   int
	FencingToken    int64
	ExitCode        int
	ArtifactKey     string
	ArtifactPresent bool
	ObservedHash    string
	At              time.Time
}

type ForkRunRecord struct {
	ID        string
	Policy    string
	ElapsedMs int64
	Attempts  int
	Succeeded bool
	Events    []ForkEventRecord
}

type ForkEventRecord struct {
	Seq           int
	Type          string
	AttemptNumber int
	Step          string
	StartMs       int64
	BackoffMs     int64
}

type ForkRecord struct {
	ID        string
	JobID     string
	AfterSeq  int64
	Seed      uint64
	CreatedAt time.Time
	Runs      []ForkRunRecord
}

func Open(path string) (*Store, error) {
	return nil, ErrNotImplemented
}

func (s *Store) Close() error { return nil }

// CreateJob inserts the job as pending, three pending steps in workflow order,
// and a job_created event, in one transaction.
func (s *Store) CreateJob(ctx context.Context, job Job) error {
	return ErrNotImplemented
}

// Claim leases one step when it is pending, or leased and expired, and every
// earlier step is succeeded. jobID may be empty. now is the caller's clock,
// not time.Now() inside SQL. Lost races return (Claim{}, false, nil).
func (s *Store) Claim(ctx context.Context, jobID, step, workerID string, ttl time.Duration, now time.Time) (Claim, bool, error) {
	return Claim{}, false, ErrNotImplemented
}

// ClaimNext is Claim for the oldest claimable step. jobID empty searches all jobs.
func (s *Store) ClaimNext(ctx context.Context, workerID string, ttl time.Duration, now time.Time, jobID string) (Claim, bool, error) {
	return Claim{}, false, ErrNotImplemented
}

// Ack commits the step only when status is leased, the fencing token and
// attempt id match, and lease_expires_at > now. The manifest ack also writes
// job_completed in the same transaction. A lost CAS returns Won=false and
// changes nothing.
func (s *Store) Ack(ctx context.Context, in AckInput, now time.Time) (AckResult, error) {
	return AckResult{}, ErrNotImplemented
}

// RejectAck appends ack_rejected and does not update steps or jobs.
func (s *Store) RejectAck(ctx context.Context, in AckInput, now time.Time) error {
	return ErrNotImplemented
}

// FailStep is the reported-failure transition. It compare-and-sets the fencing
// token. Below workflow.MaxAttempts the step returns to pending. At the cap
// the step and the job become failed.
func (s *Store) FailStep(ctx context.Context, jobID, step, workerID, attemptID string, token int64, reason string, now time.Time) (bool, error) {
	return false, ErrNotImplemented
}

// RecordWorkerExit appends worker_exited and does not update steps.
func (s *Store) RecordWorkerExit(ctx context.Context, in WorkerExit) error {
	return ErrNotImplemented
}

func (s *Store) GetJob(ctx context.Context, jobID string) (Job, error) {
	return Job{}, ErrNotImplemented
}

func (s *Store) ListSteps(ctx context.Context, jobID string) ([]Step, error) {
	return nil, ErrNotImplemented
}

func (s *Store) ListAttempts(ctx context.Context, jobID, step string) ([]Attempt, error) {
	return nil, ErrNotImplemented
}

func (s *Store) ListEvents(ctx context.Context, jobID string) ([]event.Event, error) {
	return nil, ErrNotImplemented
}

// LatestRunningJob returns the newest job whose status is pending or running.
func (s *Store) LatestRunningJob(ctx context.Context) (Job, bool, error) {
	return Job{}, false, ErrNotImplemented
}

// SaveFork writes forks, fork_runs, and fork_events only. It must not insert
// into events or update steps.
func (s *Store) SaveFork(ctx context.Context, rec ForkRecord) error {
	return ErrNotImplemented
}
