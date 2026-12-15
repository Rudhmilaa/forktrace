// Package worker runs image_v1 steps in a separate process from the API.
//
// Publish with imagepipe.Publish. The crash point is after a fresh thumbnail
// publish returns nil and before Ack. The adopt path does not crash and does
// not rewrite a valid file. A lost Ack calls RejectAck and leaves the artifact.
package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"forktrace/internal/imagepipe"
	"forktrace/internal/store"
	"forktrace/internal/workflow"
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
	if cfg.WorkerID == "" {
		cfg.WorkerID = fmt.Sprintf("worker-%d", os.Getpid())
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 200 * time.Millisecond
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = workflow.DemoLeaseTTL
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := os.MkdirAll(cfg.Scratch, 0o755); err != nil {
		return err
	}

	blocked := false
	idleSince := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		claim, ok, err := st.ClaimNext(ctx, cfg.WorkerID, cfg.LeaseTTL, time.Now(), cfg.JobID)
		if err != nil {
			return err
		}
		if !ok {
			if cfg.Once {
				return nil
			}
			done, err := jobTerminal(ctx, st, cfg.JobID)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
			if cfg.MaxIdle > 0 && time.Since(idleSince) >= cfg.MaxIdle && !leaseOutstanding(ctx, st, cfg.JobID) {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(cfg.PollInterval):
			}
			continue
		}
		idleSince = time.Now()
		if cfg.BlockAfterClaimFile != "" && !blocked {
			blocked = true
			if err := waitUntilRemoved(ctx, cfg.BlockAfterClaimFile, cfg.WorkerID); err != nil {
				return err
			}
		}
		if err := execute(ctx, st, cfg, claim); err != nil {
			return err
		}
		if cfg.Once {
			return nil
		}
	}
}

func jobTerminal(ctx context.Context, st *store.Store, jobID string) (bool, error) {
	if jobID == "" {
		_, running, err := st.LatestRunningJob(ctx)
		if err != nil {
			return false, err
		}
		return !running, nil
	}
	job, err := st.GetJob(ctx, jobID)
	if err != nil {
		return false, err
	}
	return job.Status == workflow.JobCompleted || job.Status == workflow.JobFailed, nil
}

func leaseOutstanding(ctx context.Context, st *store.Store, jobID string) bool {
	if jobID == "" {
		return false
	}
	steps, err := st.ListSteps(ctx, jobID)
	if err != nil {
		return false
	}
	now := time.Now()
	for _, step := range steps {
		if step.Status == workflow.StepLeased && step.LeaseExpiresAt != nil && step.LeaseExpiresAt.After(now) {
			return true
		}
	}
	return false
}

func waitUntilRemoved(ctx context.Context, path, workerID string) error {
	if err := os.WriteFile(path, []byte(workerID), 0o644); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func execute(ctx context.Context, st *store.Store, cfg Config, claim store.Claim) error {
	abs, rel, err := imagepipe.StablePath(cfg.Scratch, claim.JobID, claim.Step)
	if err != nil {
		return err
	}
	if info, err := os.Stat(abs); err == nil && !info.IsDir() {
		hash, verr := imagepipe.Validate(claim.Step, abs)
		if verr == nil {
			return finishAck(ctx, st, cfg, claim, rel, hash, true)
		}
		if _, qerr := imagepipe.Quarantine(abs, claim.FencingToken); qerr != nil {
			return qerr
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	partial, err := imagepipe.PartialPath(cfg.Scratch, claim.JobID, claim.Step, claim.AttemptID)
	if err != nil {
		return err
	}
	if err := produce(ctx, st, cfg, claim, partial); err != nil {
		return recordFailure(ctx, st, claim, err)
	}
	if err := imagepipe.Publish(partial, abs); err != nil {
		if errors.Is(err, imagepipe.ErrExists) {
			hash, verr := imagepipe.Validate(claim.Step, abs)
			if verr != nil {
				return verr
			}
			return finishAck(ctx, st, cfg, claim, rel, hash, true)
		}
		return recordFailure(ctx, st, claim, err)
	}
	if claim.Step == string(workflow.StepThumbnail) && cfg.CrashAfter == workflow.CrashThumbnailPublished {
		fmt.Fprintf(os.Stderr, "crash after %s\n", workflow.CrashThumbnailPublished)
		os.Exit(workflow.CrashExitCode)
	}
	hash, err := imagepipe.HashFile(abs)
	if err != nil {
		return err
	}
	return finishAck(ctx, st, cfg, claim, rel, hash, false)
}

func produce(ctx context.Context, st *store.Store, cfg Config, claim store.Claim, partial string) error {
	switch workflow.StepName(claim.Step) {
	case workflow.StepNormalize:
		job, err := st.GetJob(ctx, claim.JobID)
		if err != nil {
			return err
		}
		return imagepipe.Normalize(job.InputKey, partial)
	case workflow.StepThumbnail:
		src, _, err := imagepipe.StablePath(cfg.Scratch, claim.JobID, string(workflow.StepNormalize))
		if err != nil {
			return err
		}
		return imagepipe.Thumbnail(src, partial)
	case workflow.StepManifest:
		job, err := st.GetJob(ctx, claim.JobID)
		if err != nil {
			return err
		}
		norm, _, err := imagepipe.StablePath(cfg.Scratch, claim.JobID, string(workflow.StepNormalize))
		if err != nil {
			return err
		}
		thumb, _, err := imagepipe.StablePath(cfg.Scratch, claim.JobID, string(workflow.StepThumbnail))
		if err != nil {
			return err
		}
		return imagepipe.WriteManifest(claim.JobID, job.InputKey, norm, thumb, partial)
	default:
		return fmt.Errorf("unknown step %s", claim.Step)
	}
}

func finishAck(ctx context.Context, st *store.Store, cfg Config, claim store.Claim, rel, hash string, adopted bool) error {
	in := store.AckInput{
		JobID:        claim.JobID,
		Step:         claim.Step,
		FencingToken: claim.FencingToken,
		AttemptID:    claim.AttemptID,
		WorkerID:     cfg.WorkerID,
		ArtifactKey:  rel,
		ResultHash:   hash,
		Adopted:      adopted,
	}
	res, err := st.Ack(ctx, in, time.Now())
	if err != nil {
		return err
	}
	if res.Won {
		return nil
	}
	return st.RejectAck(ctx, in, time.Now())
}

func recordFailure(ctx context.Context, st *store.Store, claim store.Claim, cause error) error {
	_, err := st.FailStep(ctx, claim.JobID, claim.Step, claim.WorkerID, claim.AttemptID, claim.FencingToken, cause.Error(), time.Now())
	if err != nil {
		return err
	}
	return nil
}
