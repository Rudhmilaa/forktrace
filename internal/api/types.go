// Package api is the demo HTTP server. The worker is a child process.
package api

import (
	"forktrace/internal/event"
	"forktrace/internal/simulate"
)

const EvidenceLiveLease = "steps row plus filesystem stat"

type JobView struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	Workflow   string `json:"workflow"`
	InputKey   string `json:"input_key"`
	CrashAfter string `json:"crash_after,omitempty"`
	CreatedAt  string `json:"created_at"`
	UpdatedAt  string `json:"updated_at"`
}

type StepView struct {
	Name           string `json:"name"`
	Status         string `json:"status"`
	AttemptNumber  int    `json:"attempt_number"`
	AttemptID      string `json:"attempt_id,omitempty"`
	WorkerID       string `json:"worker_id,omitempty"`
	FencingToken   int64  `json:"fencing_token"`
	LeaseExpiresAt string `json:"lease_expires_at,omitempty"`
	ArtifactKey    string `json:"artifact_key,omitempty"`
	ResultHash     string `json:"result_hash,omitempty"`
	Adopted        bool   `json:"adopted"`
	Verified       bool   `json:"verified"`
}

type LeaseView struct {
	Step            string `json:"step"`
	AttemptNumber   int    `json:"attempt_number"`
	AttemptID       string `json:"attempt_id"`
	WorkerID        string `json:"worker_id"`
	FencingToken    int64  `json:"fencing_token"`
	LeaseExpiresAt  string `json:"lease_expires_at"`
	Expired         bool   `json:"expired"`
	ArtifactKey     string `json:"artifact_key"`
	ArtifactPresent bool   `json:"artifact_present"`
	ObservedHash    string `json:"observed_hash,omitempty"`
	Acknowledged    bool   `json:"acknowledged"`
	Evidence        string `json:"evidence"`
}

type LiveView struct {
	OutstandingLease *LeaseView `json:"outstanding_lease"`
}

type Timeline struct {
	Job    JobView       `json:"job"`
	Steps  []StepView    `json:"steps"`
	Events []event.Event `json:"events"`
	Live   LiveView      `json:"live"`
}

type DemoStart struct {
	JobID    string `json:"job_id"`
	WorkerID string `json:"worker_id"`
	Status   string `json:"status"`
}

type ForkRequest struct {
	AfterSeq int64  `json:"after_seq"`
	Seed     uint64 `json:"seed"`
}

type ForkView struct {
	ForkID      string        `json:"fork_id"`
	JobID       string        `json:"job_id"`
	Simulated   bool          `json:"simulated"`
	AfterSeq    int64         `json:"after_seq"`
	Seed        uint64        `json:"seed"`
	Step        string        `json:"step"`
	Prefix      []event.Event `json:"prefix"`
	Fixed       simulate.Run  `json:"fixed"`
	Exponential simulate.Run  `json:"exponential"`
}
