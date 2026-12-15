package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"forktrace/internal/event"
	"forktrace/internal/workflow"
)

func TestLeaseCASAndForkIsolation(t *testing.T) {
	ctx := context.Background()
	st := openTestDB(t)
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	if err := st.CreateJob(ctx, Job{
		ID:         "job_test",
		Status:     workflow.JobRunning,
		Workflow:   workflow.NameImageV1,
		InputKey:   "demo/sample.png",
		CrashAfter: workflow.CrashThumbnailPublished,
		CreatedAt:  now,
	}); err != nil {
		t.Fatal(err)
	}
	job, err := st.GetJob(ctx, "job_test")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != workflow.JobPending {
		t.Fatalf("status = %s", job.Status)
	}

	first, ok, err := st.Claim(ctx, "job_test", "normalize", "worker-a", 2*time.Second, now)
	if err != nil || !ok {
		t.Fatalf("first claim ok=%v err=%v", ok, err)
	}
	if first.FencingToken != 1 || first.AttemptNumber != 1 || first.PreviousLeaseExpired {
		t.Fatalf("first claim = %+v", first)
	}
	if _, ok, err := st.Claim(ctx, "job_test", "normalize", "worker-b", 2*time.Second, now.Add(500*time.Millisecond)); err != nil || ok {
		t.Fatalf("early claim ok=%v err=%v", ok, err)
	}
	second, ok, err := st.Claim(ctx, "job_test", "normalize", "worker-b", 2*time.Second, now.Add(2*time.Second))
	if err != nil || !ok {
		t.Fatalf("expired claim ok=%v err=%v", ok, err)
	}
	if second.FencingToken != 2 || !second.PreviousLeaseExpired || second.SupersedesAttemptID != first.AttemptID {
		t.Fatalf("second claim = %+v", second)
	}

	eventsBefore, err := st.ListEvents(ctx, "job_test")
	if err != nil {
		t.Fatal(err)
	}
	lost, err := st.Ack(ctx, AckInput{
		JobID: "job_test", Step: "normalize", FencingToken: first.FencingToken, AttemptID: first.AttemptID,
		WorkerID: "worker-a", ArtifactKey: "jobs/x/artifacts/normalize.png", ResultHash: "stale",
	}, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if lost.Won {
		t.Fatal("stale ack won")
	}
	eventsAfter, err := st.ListEvents(ctx, "job_test")
	if err != nil {
		t.Fatal(err)
	}
	if len(eventsAfter) != len(eventsBefore) {
		t.Fatalf("lost ack inserted an event: before %d after %d", len(eventsBefore), len(eventsAfter))
	}
	step, err := mustStep(ctx, st, "job_test", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if step.Status != workflow.StepLeased || step.FencingToken != 2 {
		t.Fatalf("step changed on lost ack: %+v", step)
	}
	if err := st.RejectAck(ctx, AckInput{
		JobID: "job_test", Step: "normalize", FencingToken: first.FencingToken, AttemptID: first.AttemptID, WorkerID: "worker-a",
	}, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	step, err = mustStep(ctx, st, "job_test", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if step.Status != workflow.StepLeased || step.FencingToken != 2 {
		t.Fatalf("reject changed the step: %+v", step)
	}

	won, err := st.Ack(ctx, AckInput{
		JobID: "job_test", Step: "normalize", FencingToken: second.FencingToken, AttemptID: second.AttemptID,
		WorkerID: "worker-b", ArtifactKey: "jobs/x/artifacts/normalize.png", ResultHash: "abc", Adopted: false,
	}, now.Add(2*time.Second+100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if !won.Won || won.JobCompleted {
		t.Fatalf("ack = %+v", won)
	}
	step, err = mustStep(ctx, st, "job_test", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if step.Status != workflow.StepSucceeded || step.FencingToken != 2 || step.ResultHash != "abc" || step.LeaseExpiresAt != nil {
		t.Fatalf("acked step = %+v", step)
	}
	attempts, err := st.ListAttempts(ctx, "job_test", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempts = %d", len(attempts))
	}
	events, err := st.ListEvents(ctx, "job_test")
	if err != nil {
		t.Fatal(err)
	}
	if countEvents(events, event.StepLeased, "normalize") != 2 {
		t.Fatalf("events = %+v", events)
	}
	if countEvents(events, event.AckRejected, "normalize") != 1 {
		t.Fatalf("missing ack_rejected: %+v", events)
	}
	if _, err := st.GetJob(ctx, "missing"); err != ErrNotFound {
		t.Fatalf("missing job err = %v", err)
	}
}

func TestTwoOpensContend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "race.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	if err := st.CreateJob(context.Background(), Job{
		ID: "job_race", Workflow: workflow.NameImageV1, InputKey: "in.png", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	other, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	type result struct {
		ok    bool
		token int64
		err   error
	}
	results := make([]result, 2)
	start := make(chan struct{})
	for i, db := range []*Store{st, other} {
		wg.Add(1)
		go func(i int, db *Store) {
			defer wg.Done()
			<-start
			claim, ok, err := db.Claim(ctx, "job_race", "normalize", "worker", time.Second, now)
			results[i] = result{ok: ok, token: claim.FencingToken, err: err}
		}(i, db)
	}
	close(start)
	wg.Wait()
	wins := 0
	for _, res := range results {
		if res.err != nil {
			t.Fatal(res.err)
		}
		if res.ok {
			wins++
			if res.token != 1 {
				t.Fatalf("token = %d", res.token)
			}
		}
	}
	if wins != 1 {
		t.Fatalf("wins = %d", wins)
	}
	events, err := st.ListEvents(ctx, "job_race")
	if err != nil {
		t.Fatal(err)
	}
	if countEvents(events, event.StepLeased, "normalize") != 1 {
		t.Fatalf("events = %+v", events)
	}
}

func TestFailStepAndSaveFork(t *testing.T) {
	ctx := context.Background()
	st := openTestDB(t)
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	if err := st.CreateJob(ctx, Job{
		ID: "job_fail", Workflow: workflow.NameImageV1, InputKey: "in.png", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	var claim Claim
	for attempt := 1; attempt <= workflow.MaxAttempts; attempt++ {
		var ok bool
		var err error
		claim, ok, err = st.Claim(ctx, "job_fail", "normalize", "worker-a", time.Second, now.Add(time.Duration(attempt)*time.Second))
		if err != nil || !ok {
			t.Fatalf("claim %d ok=%v err=%v", attempt, ok, err)
		}
		if claim.AttemptNumber != attempt {
			t.Fatalf("attempt = %d", claim.AttemptNumber)
		}
		lost, err := st.FailStep(ctx, "job_fail", "normalize", "worker-a", claim.AttemptID, claim.FencingToken+9, "nope", now)
		if err != nil || lost {
			t.Fatalf("lost fail won=%v err=%v", lost, err)
		}
		won, err := st.FailStep(ctx, "job_fail", "normalize", "worker-a", claim.AttemptID, claim.FencingToken, "boom", now)
		if err != nil || !won {
			t.Fatalf("fail %d won=%v err=%v", attempt, won, err)
		}
	}
	job, err := st.GetJob(ctx, "job_fail")
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != workflow.JobFailed {
		t.Fatalf("job status = %s", job.Status)
	}
	step, err := mustStep(ctx, st, "job_fail", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if step.Status != workflow.StepFailed || step.FencingToken != claim.FencingToken || step.LeaseExpiresAt != nil {
		t.Fatalf("failed step = %+v", step)
	}
	events, err := st.ListEvents(ctx, "job_fail")
	if err != nil {
		t.Fatal(err)
	}
	var terminal int
	for _, ev := range events {
		if ev.Type != event.StepFailed {
			continue
		}
		var payload event.StepFailedPayload
		if err := json.Unmarshal(ev.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.Terminal {
			terminal++
		}
	}
	if terminal != 1 || countEvents(events, event.StepFailed, "normalize") != workflow.MaxAttempts {
		t.Fatalf("failed events terminal=%d list=%+v", terminal, events)
	}
	before := len(events)
	if err := st.SaveFork(ctx, ForkRecord{
		ID: "fork_1", JobID: "job_fail", AfterSeq: 1, Seed: 42, CreatedAt: now,
		Runs: []ForkRunRecord{{
			ID: "run_1", Policy: "fixed", ElapsedMs: 10, Attempts: 1, Succeeded: true,
			Events: []ForkEventRecord{{Seq: 1, Type: "sim_attempt_started", Step: "normalize", AttemptNumber: 1}},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	events, err = st.ListEvents(ctx, "job_fail")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != before {
		t.Fatalf("fork wrote real events: before %d after %d", before, len(events))
	}
	step, err = mustStep(ctx, st, "job_fail", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if step.Status != workflow.StepFailed {
		t.Fatalf("fork changed step: %+v", step)
	}
}

func openTestDB(t *testing.T) *Store {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func mustStep(ctx context.Context, st *Store, jobID, name string) (Step, error) {
	steps, err := st.ListSteps(ctx, jobID)
	if err != nil {
		return Step{}, err
	}
	for _, step := range steps {
		if step.Name == name {
			return step, nil
		}
	}
	return Step{}, ErrNotFound
}

func countEvents(events []event.Event, typ event.Type, step string) int {
	n := 0
	for _, ev := range events {
		if ev.Type == typ && ev.Step == step {
			n++
		}
	}
	return n
}
