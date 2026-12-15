package worker_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"forktrace/internal/event"
	"forktrace/internal/id"
	"forktrace/internal/store"
	"forktrace/internal/supervisor"
	"forktrace/internal/workflow"
)

func TestCrashPublishBeforeAckThenRecover(t *testing.T) {
	root := moduleRoot(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "forktrace")
	buildForktrace(t, root, bin)

	st, db, scratch, jobID := openJob(t, dir)
	db = absPath(t, db)
	scratch = absPath(t, scratch)

	workerA := startWorker(t, bin, root, workerArgs(db, scratch, jobID, "worker-a", "5s", "--crash-after", workflow.CrashThumbnailPublished)...)
	waitExit(t, st, jobID, workerA, workflow.CrashExitCode)
	// This test process is the parent that observed the exit. Recording it does
	// not acknowledge the step or release the lease.
	if err := supervisor.RecordObservedExit(context.Background(), st, jobID, "worker-a", scratch, workflow.CrashExitCode, time.Now()); err != nil {
		failJob(t, st, jobID, []*workerProc{workerA}, "record observed exit: %v", err)
	}

	thumbPath := filepath.Join(scratch, "jobs", jobID, "artifacts", "thumbnail.png")
	if _, err := os.Stat(thumbPath); err != nil {
		failJob(t, st, jobID, []*workerProc{workerA}, "thumbnail.png: %v", err)
	}
	thumb := mustStep(t, st, jobID, string(workflow.StepThumbnail))
	if thumb.Status != workflow.StepLeased {
		failJob(t, st, jobID, []*workerProc{workerA}, "thumbnail status = %s, want %s", thumb.Status, workflow.StepLeased)
	}
	ev := mustEvents(t, st, jobID)
	for _, e := range ev {
		if e.Type == event.StepCompleted && e.Step == string(workflow.StepThumbnail) {
			failJob(t, st, jobID, []*workerProc{workerA}, "thumbnail step_completed exists before ack")
		}
	}
	if ok, err := hasControllerExit(ev, workflow.CrashExitCode); err != nil || !ok {
		failJob(t, st, jobID, []*workerProc{workerA}, "worker_exited source controller exit %d: ok=%v err=%v", workflow.CrashExitCode, ok, err)
	}

	hashBefore, modBefore, err := fingerprint(thumbPath)
	if err != nil {
		failJob(t, st, jobID, []*workerProc{workerA}, "fingerprint thumbnail: %v", err)
	}
	if thumb.LeaseExpiresAt == nil {
		failJob(t, st, jobID, []*workerProc{workerA}, "thumbnail LeaseExpiresAt is nil")
	}
	expires := *thumb.LeaseExpiresAt
	if !time.Now().Before(expires) {
		failJob(t, st, jobID, []*workerProc{workerA}, "now %s is not before thumbnail lease expiry %s", time.Now().Format(time.RFC3339Nano), expires.Format(time.RFC3339Nano))
	}

	workerB := startWorker(t, bin, root, workerArgs(db, scratch, jobID, "worker-b", "5s")...)
	watchUntil := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(watchUntil) {
		if !time.Now().Before(expires) {
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "thumbnail lease expired during the 400ms pre-expiry window (expires %s)", expires.Format(time.RFC3339Nano))
		}
		ev = mustEvents(t, st, jobID)
		if hasLeasedAttempt(ev, string(workflow.StepThumbnail), 2) {
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "thumbnail step_leased attempt 2 appeared before the first lease expired")
		}
		time.Sleep(20 * time.Millisecond)
	}

	waitJobStatus(t, st, jobID, workflow.JobCompleted, 20*time.Second, workerB)

	hashAfter, modAfter, err := fingerprint(thumbPath)
	if err != nil {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "fingerprint thumbnail after recovery: %v", err)
	}
	if hashAfter != hashBefore || !modAfter.Equal(modBefore) {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "thumbnail.png changed hash %s -> %s mtime %s -> %s", hashBefore, hashAfter, modBefore.Format(time.RFC3339Nano), modAfter.Format(time.RFC3339Nano))
	}
	n, paths, err := countLogicalArtifacts(scratch, "thumbnail.png")
	if err != nil || n != 1 {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "thumbnail.png count = %d paths %v err %v", n, paths, err)
	}

	thumbAttempts := mustAttempts(t, st, jobID, string(workflow.StepThumbnail))
	if len(thumbAttempts) != 2 {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "thumbnail attempts = %d, want 2: %+v", len(thumbAttempts), thumbAttempts)
	}
	normAttempts := mustAttempts(t, st, jobID, string(workflow.StepNormalize))
	if len(normAttempts) != 1 {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "normalize attempts = %d, want 1: %+v", len(normAttempts), normAttempts)
	}
	manifest := mustStep(t, st, jobID, string(workflow.StepManifest))
	if manifest.Status != workflow.StepSucceeded {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "manifest status = %s, want %s", manifest.Status, workflow.StepSucceeded)
	}
	thumb = mustStep(t, st, jobID, string(workflow.StepThumbnail))
	if !thumb.Adopted || thumb.ResultHash != hashBefore {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "thumbnail adopted=%v result hash %q, want adopted true and %s", thumb.Adopted, thumb.ResultHash, hashBefore)
	}

	ev = mustEvents(t, st, jobID)
	if !thumbnailAdopted(t, ev) {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "no thumbnail step_completed payload with adopted true")
	}
	if countEvents(ev, event.JobCompleted, "") == 0 {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "missing job_completed")
	}
	t.Logf("thumbnail hash %s", hashAfter)
	t.Logf("thumbnail attempts %s then %s", thumbAttempts[0].ID, thumbAttempts[1].ID)
	t.Logf("events:\n%s", mustEncode(ev))
}

func TestTwoWorkersContendForStep(t *testing.T) {
	root := moduleRoot(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "forktrace")
	buildForktrace(t, root, bin)

	st, db, scratch, jobID := openJob(t, dir)
	db = absPath(t, db)
	scratch = absPath(t, scratch)
	hold := absPath(t, filepath.Join(dir, "hold"))
	stepName := string(workflow.StepNormalize)

	workerA := startWorker(t, bin, root, workerArgs(db, scratch, jobID, "worker-a", "3s", "--block-after-claim", hold)...)
	waitForFile(t, st, jobID, workerA, hold, 15*time.Second)

	workerB := startWorker(t, bin, root, workerArgs(db, scratch, jobID, "worker-b", "3s")...)
	var tokenA int64
	held := false
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if workerA.exited() {
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "worker A exited before normalize stayed leased: %v", workerA.waitErr())
		}
		step := mustStep(t, st, jobID, stepName)
		ev := mustEvents(t, st, jobID)
		if step.WorkerID == "worker-a" && countEvents(ev, event.StepLeased, stepName) == 1 {
			tokenA = step.FencingToken
			held = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !held {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "within 1s, normalize was not leased by worker-a with one step_leased event")
	}

	deadline = time.Now().Add(15 * time.Second)
	for {
		step := mustStep(t, st, jobID, stepName)
		ev := mustEvents(t, st, jobID)
		if hasLeasedAttempt(ev, stepName, 2) || step.WorkerID == "worker-b" {
			break
		}
		if workerB.exited() {
			step = mustStep(t, st, jobID, stepName)
			ev = mustEvents(t, st, jobID)
			if hasLeasedAttempt(ev, stepName, 2) || step.WorkerID == "worker-b" {
				break
			}
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "worker B exited before winning normalize: %v (worker %s)", workerB.waitErr(), step.WorkerID)
		}
		if time.Now().After(deadline) {
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "worker B did not win normalize after lease expiry (worker %s)", step.WorkerID)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := os.Remove(hold); err != nil {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "remove hold file: %v", err)
	}

	deadline = time.Now().Add(30 * time.Second)
	for {
		job := mustJob(t, st, jobID)
		ev := mustEvents(t, st, jobID)
		if job.Status == workflow.JobCompleted && countEvents(ev, event.AckRejected, "") > 0 {
			break
		}
		if workerA.exited() && workerB.exited() {
			job = mustJob(t, st, jobID)
			ev = mustEvents(t, st, jobID)
			if job.Status == workflow.JobCompleted && countEvents(ev, event.AckRejected, "") > 0 {
				break
			}
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "workers exited before ack_rejected and completion, status %s: A=%v B=%v", job.Status, workerA.waitErr(), workerB.waitErr())
		}
		if job.Status == workflow.JobFailed || time.Now().After(deadline) {
			failJob(t, st, jobID, []*workerProc{workerA, workerB}, "want ack_rejected and job completed, status %s", job.Status)
		}
		time.Sleep(50 * time.Millisecond)
	}

	job := mustJob(t, st, jobID)
	if job.Status != workflow.JobCompleted {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "job status = %s, want completed", job.Status)
	}
	norm := mustStep(t, st, jobID, stepName)
	if norm.Status != workflow.StepSucceeded {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "normalize status = %s, want succeeded", norm.Status)
	}
	if norm.FencingToken == tokenA || norm.FencingToken <= 1 {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "succeeded normalize fencing token = %d, worker A token = %d", norm.FencingToken, tokenA)
	}
	n, paths, err := countLogicalArtifacts(scratch, "normalize.png")
	if err != nil || n != 1 {
		failJob(t, st, jobID, []*workerProc{workerA, workerB}, "normalize.png count = %d paths %v err %v", n, paths, err)
	}
}

func buildForktrace(t *testing.T, root, bin string) {
	t.Helper()
	cmd := exec.Command("go", "build", "-o", bin, "forktrace/cmd/forktrace")
	cmd.Dir = root
	cmd.Env = commandEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
}

func openJob(t *testing.T, dir string) (*store.Store, string, string, string) {
	t.Helper()
	root := moduleRoot(t)
	sample := filepath.Join(root, "demo", "sample.png")
	if _, err := os.Stat(sample); err != nil {
		t.Fatalf("sample image: %v", err)
	}
	db := filepath.Join(dir, "forktrace.db")
	scratch := filepath.Join(dir, "scratch")
	if err := os.MkdirAll(scratch, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(db)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	jobID := id.New("job")
	err = st.CreateJob(context.Background(), store.Job{
		ID:         jobID,
		Status:     workflow.JobPending,
		Workflow:   workflow.NameImageV1,
		InputKey:   sample,
		CrashAfter: workflow.CrashThumbnailPublished,
		CreatedAt:  time.Date(2026, 12, 15, 17, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	return st, db, scratch, jobID
}

func workerArgs(db, scratch, jobID, workerID, ttl string, extra ...string) []string {
	args := []string{
		"worker",
		"--db", db,
		"--scratch", scratch,
		"--job", jobID,
		"--worker-id", workerID,
		"--lease-ttl", ttl,
		"--poll", "50ms",
	}
	return append(args, extra...)
}

type workerProc struct {
	name string
	cmd  *exec.Cmd
	buf  *bytes.Buffer
	done chan struct{}
	err  error
}

func startWorker(t *testing.T, bin, root string, args ...string) *workerProc {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Dir = root
	cmd.Env = commandEnv()
	buf := &bytes.Buffer{}
	cmd.Stdout = buf
	cmd.Stderr = buf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", filepath.Base(bin), err)
	}
	name := "worker"
	for i, arg := range args {
		if arg == "--worker-id" && i+1 < len(args) {
			name = args[i+1]
		}
	}
	wp := &workerProc{name: name, cmd: cmd, buf: buf, done: make(chan struct{})}
	go func() {
		wp.err = cmd.Wait()
		close(wp.done)
	}()
	t.Cleanup(func() { _ = wp.stop() })
	return wp
}

func (w *workerProc) exited() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

func (w *workerProc) waitErr() error {
	<-w.done
	return w.err
}

func (w *workerProc) output() string {
	<-w.done
	return w.buf.String()
}

func (w *workerProc) stop() string {
	select {
	case <-w.done:
	default:
		if w.cmd.Process != nil {
			_ = w.cmd.Process.Kill()
		}
		<-w.done
	}
	return w.buf.String()
}

func waitExit(t *testing.T, st *store.Store, jobID string, wp *workerProc, code int) {
	t.Helper()
	select {
	case <-wp.done:
	case <-time.After(20 * time.Second):
		failJob(t, st, jobID, []*workerProc{wp}, "worker %s did not exit", wp.name)
	}
	err := wp.waitErr()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != code {
		failJob(t, st, jobID, []*workerProc{wp}, "worker %s exit %v, want %d", wp.name, err, code)
	}
}

func waitForFile(t *testing.T, st *store.Store, jobID string, wp *workerProc, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if wp.exited() {
			failJob(t, st, jobID, []*workerProc{wp}, "worker %s exited before creating %s: %v", wp.name, path, wp.waitErr())
		}
		if time.Now().After(deadline) {
			failJob(t, st, jobID, []*workerProc{wp}, "timed out waiting for %s", path)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitJobStatus(t *testing.T, st *store.Store, jobID, want string, timeout time.Duration, wp *workerProc) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		job := mustJob(t, st, jobID)
		if job.Status == want {
			return
		}
		if job.Status == workflow.JobFailed {
			failJob(t, st, jobID, []*workerProc{wp}, "job status = failed, want %s", want)
		}
		if wp.exited() {
			job = mustJob(t, st, jobID)
			if job.Status == want {
				return
			}
			failJob(t, st, jobID, []*workerProc{wp}, "worker %s exited before job %s: %v (status %s)", wp.name, want, wp.waitErr(), job.Status)
		}
		if time.Now().After(deadline) {
			failJob(t, st, jobID, []*workerProc{wp}, "timed out waiting for job status %s, have %s", want, job.Status)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func fingerprint(path string) (string, time.Time, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", time.Time{}, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", time.Time{}, err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), info.ModTime(), nil
}

func countLogicalArtifacts(root, name string) (int, []string, error) {
	var found []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		if info.IsDir() {
			if rel != "." && ignoredArtifactPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if ignoredArtifactPath(rel) {
			return nil
		}
		if info.Name() == name {
			found = append(found, path)
		}
		return nil
	})
	return len(found), found, err
}

func ignoredArtifactPath(rel string) bool {
	low := strings.ToLower(filepath.ToSlash(rel))
	base := strings.ToLower(filepath.Base(rel))
	if strings.Contains(low, "quarantine") || strings.Contains(base, "partial") {
		return true
	}
	if strings.HasPrefix(base, ".") || strings.Contains(base, ".tmp") || strings.HasSuffix(base, ".tmp") {
		return true
	}
	return false
}

func hasControllerExit(ev []event.Event, code int) (bool, error) {
	for _, e := range ev {
		if e.Type != event.WorkerExited || e.Source != event.SourceController {
			continue
		}
		var payload event.WorkerExitedPayload
		if len(e.Payload) == 0 {
			continue
		}
		if err := json.Unmarshal(e.Payload, &payload); err != nil {
			return false, err
		}
		if payload.ExitCode == code {
			return true, nil
		}
	}
	return false, nil
}

func thumbnailAdopted(t *testing.T, ev []event.Event) bool {
	t.Helper()
	for _, e := range ev {
		if e.Type != event.StepCompleted || e.Step != string(workflow.StepThumbnail) {
			continue
		}
		var payload event.StepCompletedPayload
		if err := json.Unmarshal(e.Payload, &payload); err != nil {
			t.Fatalf("decode thumbnail step_completed: %v\nevents:\n%s", err, mustEncode(ev))
		}
		if payload.Adopted {
			return true
		}
	}
	return false
}

func hasLeasedAttempt(ev []event.Event, step string, n int) bool {
	for _, e := range ev {
		if e.Type == event.StepLeased && e.Step == step && e.AttemptNumber == n {
			return true
		}
	}
	return false
}

func countEvents(ev []event.Event, typ event.Type, step string) int {
	n := 0
	for _, e := range ev {
		if e.Type != typ {
			continue
		}
		if step != "" && e.Step != step {
			continue
		}
		n++
	}
	return n
}

func mustEvents(t *testing.T, st *store.Store, jobID string) []event.Event {
	t.Helper()
	ev, err := st.ListEvents(context.Background(), jobID)
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	return ev
}

func mustStep(t *testing.T, st *store.Store, jobID, name string) store.Step {
	t.Helper()
	steps, err := st.ListSteps(context.Background(), jobID)
	if err != nil {
		failJob(t, st, jobID, nil, "ListSteps: %v", err)
	}
	for _, step := range steps {
		if step.Name == name {
			return step
		}
	}
	failJob(t, st, jobID, nil, "missing step %s in %+v", name, steps)
	return store.Step{}
}

func mustJob(t *testing.T, st *store.Store, jobID string) store.Job {
	t.Helper()
	job, err := st.GetJob(context.Background(), jobID)
	if err != nil {
		failJob(t, st, jobID, nil, "GetJob: %v", err)
	}
	return job
}

func mustAttempts(t *testing.T, st *store.Store, jobID, step string) []store.Attempt {
	t.Helper()
	attempts, err := st.ListAttempts(context.Background(), jobID, step)
	if err != nil {
		failJob(t, st, jobID, nil, "ListAttempts %s: %v", step, err)
	}
	return attempts
}

func failJob(t *testing.T, st *store.Store, jobID string, procs []*workerProc, format string, args ...any) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, format, args...)
	fmt.Fprintf(&b, "\nevents:\n%s", eventsJSON(st, jobID))
	for _, wp := range procs {
		if wp == nil {
			continue
		}
		fmt.Fprintf(&b, "\n%s:\n%s", wp.name, wp.stop())
	}
	t.Fatal(b.String())
}

func eventsJSON(st *store.Store, jobID string) string {
	ev, err := st.ListEvents(context.Background(), jobID)
	if err != nil {
		return fmt.Sprintf("<ListEvents: %v>", err)
	}
	return mustEncode(ev)
}

func mustEncode(v any) string {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err.Error()
	}
	return string(b)
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

func absPath(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func commandEnv() []string {
	filtered := make([]string, 0, len(os.Environ())+1)
	var path string
	for _, e := range os.Environ() {
		switch {
		case strings.HasPrefix(e, "FORKTRACE_"):
			continue
		case strings.HasPrefix(e, "PATH="):
			path = strings.TrimPrefix(e, "PATH=")
		default:
			filtered = append(filtered, e)
		}
	}
	if path == "" {
		path = "/opt/homebrew/bin"
	} else {
		path = "/opt/homebrew/bin:" + path
	}
	return append(filtered, "PATH="+path)
}
