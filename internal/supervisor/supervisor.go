package supervisor

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"

	"forktrace/internal/imagepipe"
	"forktrace/internal/store"
	"forktrace/internal/workflow"
)

type Config struct {
	Bin      string
	DBPath   string
	Scratch  string
	LeaseTTL time.Duration
}

func Spawn(ctx context.Context, cfg Config, jobID, workerID, crashAfter, blockFile string) (*exec.Cmd, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	args := []string{
		"worker",
		"--db", cfg.DBPath,
		"--scratch", cfg.Scratch,
		"--lease-ttl", cfg.LeaseTTL.String(),
		"--poll", "200ms",
		"--job", jobID,
		"--worker-id", workerID,
	}
	if crashAfter != "" {
		args = append(args, "--crash-after", crashAfter)
	}
	if blockFile != "" {
		args = append(args, "--block-after-claim", blockFile)
	}
	cmd := exec.Command(cfg.Bin, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}

// ObserveExit waits for cmd. On a non-zero exit it stats the stable artifact
// for the step still leased by workerID and calls Store.RecordWorkerExit.
func ObserveExit(ctx context.Context, st *store.Store, cmd *exec.Cmd, jobID, workerID, scratch string) error {
	err := cmd.Wait()
	code := 0
	if cmd.ProcessState != nil {
		code = cmd.ProcessState.ExitCode()
	}
	if code == 0 {
		return nil
	}
	if err == nil && code != 0 {
		err = fmt.Errorf("worker %s exited %d", workerID, code)
	}
	if recErr := RecordObservedExit(ctx, st, jobID, workerID, scratch, code, time.Now()); recErr != nil {
		if err != nil {
			return fmt.Errorf("%v; record exit: %w", err, recErr)
		}
		return recErr
	}
	return err
}

// RecordObservedExit appends worker_exited from a parent that saw the process
// die. It does not change the step row.
func RecordObservedExit(ctx context.Context, st *store.Store, jobID, workerID, scratch string, code int, at time.Time) error {
	steps, err := st.ListSteps(ctx, jobID)
	if err != nil {
		return err
	}
	in := store.WorkerExit{
		JobID:    jobID,
		WorkerID: workerID,
		ExitCode: code,
		At:       at,
	}
	for i := range steps {
		step := steps[i]
		if step.Status != workflow.StepLeased || step.WorkerID != workerID {
			continue
		}
		in.Step = step.Name
		in.AttemptID = step.AttemptID
		in.AttemptNumber = step.AttemptNumber
		in.FencingToken = step.FencingToken
		abs, rel, err := imagepipe.StablePath(scratch, jobID, step.Name)
		if err != nil {
			break
		}
		in.ArtifactKey = rel
		info, err := os.Stat(abs)
		if err == nil && !info.IsDir() {
			in.ArtifactPresent = true
			if hash, err := imagepipe.HashFile(abs); err == nil {
				in.ObservedHash = hash
			}
		}
		break
	}
	return st.RecordWorkerExit(ctx, in)
}
