// Package event is the shared event schema for real history and simulated forks.
// Real rows live in SQLite table events. Simulated rows never do.
package event

import "encoding/json"

type Type string

const (
	JobCreated          Type = "job_created"
	StepLeased          Type = "step_leased"
	StepCompleted       Type = "step_completed"
	StepFailed          Type = "step_failed"
	WorkerExited        Type = "worker_exited"
	AckRejected         Type = "ack_rejected"
	JobCompleted        Type = "job_completed"
	SimAttemptStarted   Type = "sim_attempt_started"
	SimAttemptFailed    Type = "sim_attempt_failed"
	SimAttemptSucceeded Type = "sim_attempt_succeeded"
)

type Source string

const (
	SourceAPI        Source = "api"
	SourceWorker     Source = "worker"
	SourceController Source = "controller"
	SourceSimulator  Source = "simulator"
)

// Event is one committed fact. Seq is the SQLite AUTOINCREMENT value for real
// events and is unset for simulated events, which carry their own fork-local seq.
type Event struct {
	Seq            int64           `json:"seq"`
	JobID          string          `json:"job_id"`
	Type           Type            `json:"type"`
	Step           string          `json:"step,omitempty"`
	AttemptID      string          `json:"attempt_id,omitempty"`
	AttemptNumber  int             `json:"attempt_number,omitempty"`
	WorkerID       string          `json:"worker_id,omitempty"`
	FencingToken   int64           `json:"fencing_token,omitempty"`
	LeaseExpiresAt string          `json:"lease_expires_at,omitempty"`
	ArtifactKey    string          `json:"artifact_key,omitempty"`
	ResultHash     string          `json:"result_hash,omitempty"`
	Source         Source          `json:"source"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	CreatedAt      string          `json:"created_at"`
	Simulated      bool            `json:"simulated,omitempty"`
}

type JobCreatedPayload struct {
	Workflow   string `json:"workflow"`
	InputKey   string `json:"input_key"`
	CrashAfter string `json:"crash_after,omitempty"`
}

type StepLeasedPayload struct {
	SupersedesAttemptID  string `json:"supersedes_attempt_id,omitempty"`
	PreviousLeaseExpired bool   `json:"previous_lease_expired"`
	TTLMs                int64  `json:"ttl_ms"`
}

type StepCompletedPayload struct {
	Adopted bool `json:"adopted"`
}

type StepFailedPayload struct {
	Reason   string `json:"reason"`
	Terminal bool   `json:"terminal"`
}

type WorkerExitedPayload struct {
	ExitCode        int    `json:"exit_code"`
	ArtifactPresent bool   `json:"artifact_present"`
	ObservedHash    string `json:"observed_hash,omitempty"`
}

type AckRejectedPayload struct {
	PresentedToken int64  `json:"presented_token"`
	Reason         string `json:"reason"`
}

const AckRejectReason = "fencing_token_mismatch_or_lease_expired"

func MustPayload(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
