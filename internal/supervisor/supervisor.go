// Package supervisor starts worker processes and records non-zero exits.
// A non-zero exit appends worker_exited and does not change the step row.
// Exit code 0 is a clean finish and writes no event.
package supervisor

import (
	"context"
	"errors"
	"os/exec"
	"time"

	"forktrace/internal/store"
)

type Config struct {
	Bin      string
	DBPath   string
	Scratch  string
	LeaseTTL time.Duration
}

func Spawn(ctx context.Context, cfg Config, jobID, workerID, crashAfter, blockFile string) (*exec.Cmd, error) {
	return nil, errors.New("supervisor not implemented")
}

// ObserveExit waits for cmd. On a non-zero exit it stats the stable artifact
// for the step still leased by workerID and calls Store.RecordWorkerExit.
func ObserveExit(ctx context.Context, st *store.Store, cmd *exec.Cmd, jobID, workerID, scratch string) error {
	return errors.New("supervisor not implemented")
}
