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
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"forktrace/internal/event"
	"forktrace/internal/workflow"
)

//go:embed schema.sql
var schemaSQL string

var (
	ErrNotImplemented = errors.New("not implemented")
	ErrNotFound       = errors.New("not found")
)

type Store struct {
	db *sql.DB
}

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

const (
	outcomeLeased     = "leased"
	outcomeSuperseded = "superseded"
	outcomeSucceeded  = "succeeded"
	outcomeFailed     = "failed"

	jobColumns = `id, status, workflow, input_key, crash_after, created_at, updated_at`
)

type pragmaQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ctx := context.Background()
	if err := setPragmas(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	if err := verifyPragmas(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	if err := applySchema(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

func applySchema(ctx context.Context, db *sql.DB) error {
	for _, part := range strings.Split(schemaSQL, ";") {
		stmt := strings.TrimSpace(part)
		if stmt == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
	}
	return nil
}

func setPragmas(ctx context.Context, q pragmaQuerier) error {
	pragmas := []string{
		"PRAGMA busy_timeout=5000",
		"PRAGMA foreign_keys=ON",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=FULL",
	}
	for _, pragma := range pragmas {
		rows, err := q.QueryContext(ctx, pragma)
		if err != nil {
			return fmt.Errorf("%s: %w", pragma, err)
		}
		rows.Close()
	}
	return nil
}

func verifyPragmas(ctx context.Context, db *sql.DB) error {
	var busy int
	if err := db.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil {
		return fmt.Errorf("read busy_timeout: %w", err)
	}
	if busy != 5000 {
		return fmt.Errorf("busy_timeout = %d", busy)
	}
	var fk int
	if err := db.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&fk); err != nil {
		return fmt.Errorf("read foreign_keys: %w", err)
	}
	if fk != 1 {
		return fmt.Errorf("foreign_keys = %d", fk)
	}
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return fmt.Errorf("read journal_mode: %w", err)
	}
	if mode != "wal" {
		return fmt.Errorf("journal_mode = %s", mode)
	}
	var syncMode int
	if err := db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&syncMode); err != nil {
		return fmt.Errorf("read synchronous: %w", err)
	}
	if syncMode != 2 {
		return fmt.Errorf("synchronous = %d", syncMode)
	}
	return nil
}

type tx struct {
	conn *sql.Conn
	done bool
}

func (s *Store) beginImmediate(ctx context.Context) (*tx, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("store is closed")
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	if err := setPragmas(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		conn.Close()
		return nil, fmt.Errorf("begin immediate: %w", err)
	}
	return &tx{conn: conn}, nil
}

func (t *tx) commit(ctx context.Context) error {
	if t == nil || t.done {
		return errors.New("transaction already finished")
	}
	_, err := t.conn.ExecContext(ctx, "COMMIT")
	if err != nil {
		_, _ = t.conn.ExecContext(context.Background(), "ROLLBACK")
	}
	t.done = true
	cerr := t.conn.Close()
	if err != nil {
		return err
	}
	return cerr
}

func (t *tx) rollback() {
	if t == nil || t.done {
		return
	}
	_, _ = t.conn.ExecContext(context.Background(), "ROLLBACK")
	t.done = true
	t.conn.Close()
}

func insertEvent(ctx context.Context, conn *sql.Conn, ev event.Event) error {
	payload := string(ev.Payload)
	if payload == "" {
		payload = "{}"
	}
	_, err := conn.ExecContext(ctx, `
		INSERT INTO events (
			job_id, type, step, attempt_id, attempt_number, worker_id, fencing_token,
			lease_expires_at, artifact_key, result_hash, source, payload_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.JobID,
		string(ev.Type),
		ev.Step,
		ev.AttemptID,
		ev.AttemptNumber,
		ev.WorkerID,
		ev.FencingToken,
		ev.LeaseExpiresAt,
		ev.ArtifactKey,
		ev.ResultHash,
		string(ev.Source),
		payload,
		ev.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert event %s: %w", ev.Type, err)
	}
	return nil
}

func stamp(t time.Time) string {
	return workflow.FormatTime(t)
}

func orNow(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now()
	}
	return t
}

func bit(v bool) int {
	if v {
		return 1
	}
	return 0
}

func rowsAffected(res sql.Result) (int64, error) {
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return n, nil
}
