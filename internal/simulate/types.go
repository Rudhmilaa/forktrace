// Package simulate is a pure counterfactual retry model.
// It must not open a database, spawn a worker, or write an artifact.
package simulate

import "forktrace/internal/event"

const (
	PolicyFixed             = "fixed"
	PolicyExponential       = "exponential"
	BaseMs            int64 = 1000
	CapMs             int64 = 30000
	MaxAttempts             = 8
)

type ScheduledAttempt struct {
	Number    int    `json:"number"`
	StartMs   int64  `json:"start_ms"`
	Outcome   string `json:"outcome"`
	BackoffMs int64  `json:"backoff_ms"`
}

type SimEvent struct {
	Seq           int    `json:"seq"`
	Type          string `json:"type"`
	Step          string `json:"step"`
	AttemptNumber int    `json:"attempt_number"`
	StartMs       int64  `json:"start_ms"`
	BackoffMs     int64  `json:"backoff_ms"`
	Source        string `json:"source"`
	Simulated     bool   `json:"simulated"`
}

type Run struct {
	Policy    string             `json:"policy"`
	ElapsedMs int64              `json:"elapsed_ms"`
	Attempts  int                `json:"attempts"`
	Succeeded bool               `json:"succeeded"`
	Schedule  []ScheduledAttempt `json:"schedule"`
	Events    []SimEvent         `json:"events"`
}

type Comparison struct {
	AfterSeq    int64         `json:"after_seq"`
	Seed        uint64        `json:"seed"`
	Step        string        `json:"step"`
	Prefix      []event.Event `json:"prefix"`
	Fixed       Run           `json:"fixed"`
	Exponential Run           `json:"exponential"`
	Simulated   bool          `json:"simulated"`
}
