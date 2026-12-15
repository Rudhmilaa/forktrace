// Package worker runs image_v1 steps in a separate process from the API.
//
// Contract: do not change Config field names or Run's signature.
// Publish with imagepipe.Publish. Call workflow crash only after a fresh
// thumbnail publish returns nil, and before Ack. The adopt path must not crash
// and must not rewrite a valid file. A lost Ack calls RejectAck and leaves the
// artifact in place.
package worker

import (
	"context"
	"time"
)

type Config struct {
	DBPath              string
	Scratch             string
	WorkerID            string
	LeaseTTL            time.Duration
	PollInterval        time.Duration
	CrashAfter          string
	JobID               string
	BlockAfterClaimFile string
	MaxIdle             time.Duration
	Once                bool
}

func Run(ctx context.Context, cfg Config) error {
	return errNotImplemented
}
