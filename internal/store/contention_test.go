package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"forktrace/internal/event"
	"forktrace/internal/id"
	"forktrace/internal/store"
	"forktrace/internal/workflow"
)

// TestMain is the out-of-process helper. A child sets FORKTRACE_HELPER and
// performs one store call, then exits without running the suite.
func TestMain(m *testing.M) {
	if kind := os.Getenv("FORKTRACE_HELPER"); kind != "" {
		if err := runHelper(kind); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runHelper(kind string) error {
	db, err := mustEnv("FORKTRACE_DB")
	if err != nil {
		return err
	}
	st, err := store.Open(db)
	if err != nil {
		return err
	}
	defer st.Close()

	switch kind {
	case "claim":
		return helperClaim(st)
	case "ack":
		return helperAck(st)
	default:
		return fmt.Errorf("unknown FORKTRACE_HELPER %q", kind)
	}
}

func helperClaim(st *store.Store) error {
	jobID, step, workerID, ttl, now, err := claimArgs()
	if err != nil {
		return err
	}
	claim, ok, err := st.Claim(context.Background(), jobID, step, workerID, ttl, now)
	if err != nil {
		return err
	}
	if !ok {
		fmt.Println("lost")
		return nil
	}
	return printJSON(claim)
}

func helperAck(st *store.Store) error {
	jobID, step, workerID, ttl, now, err := claimArgs()
	if err != nil {
		return err
	}
	if ttl <= 0 {
		return fmt.Errorf("FORKTRACE_TTL must be positive")
	}
	token, err := strconv.ParseInt(os.Getenv("FORKTRACE_TOKEN"), 10, 64)
	if err != nil {
		return fmt.Errorf("FORKTRACE_TOKEN: %w", err)
	}
	attempt, err := mustEnv("FORKTRACE_ATTEMPT")
	if err != nil {
		return err
	}
	in := store.AckInput{
		JobID:        jobID,
		Step:         step,
		FencingToken: token,
		AttemptID:    attempt,
		WorkerID:     workerID,
		ArtifactKey:  os.Getenv("FORKTRACE_ARTIFACT"),
		ResultHash:   os.Getenv("FORKTRACE_HASH"),
		Adopted:      false,
	}
	res, err := st.Ack(context.Background(), in, now)
	if err != nil {
		return err
	}
	// store.Ack leaves the step unchanged on a lost CAS. The caller records
	// ack_rejected. That event is not a step transition.
	if !res.Won {
		if err := st.RejectAck(context.Background(), in, now); err != nil {
			return err
		}
	}
	return printJSON(res)
}

func claimArgs() (jobID, step, workerID string, ttl time.Duration, now time.Time, err error) {
	jobID, err = mustEnv("FORKTRACE_JOB")
	if err != nil {
		return "", "", "", 0, time.Time{}, err
	}
	step, err = mustEnv("FORKTRACE_STEP")
	if err != nil {
		return "", "", "", 0, time.Time{}, err
	}
	workerID, err = mustEnv("FORKTRACE_WORKER")
	if err != nil {
		return "", "", "", 0, time.Time{}, err
	}
	ttl, err = time.ParseDuration(os.Getenv("FORKTRACE_TTL"))
	if err != nil {
		return "", "", "", 0, time.Time{}, fmt.Errorf("FORKTRACE_TTL: %w", err)
	}
	ms, err := strconv.ParseInt(os.Getenv("FORKTRACE_NOW"), 10, 64)
	if err != nil {
		return "", "", "", 0, time.Time{}, fmt.Errorf("FORKTRACE_NOW: %w", err)
	}
	return jobID, step, workerID, ttl, time.UnixMilli(ms).UTC(), nil
}

func mustEnv(key string) (string, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return "", fmt.Errorf("%s is empty", key)
	}
	return v, nil
}

func printJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}

func TestTwoWorkersContend(t *testing.T) {
	st, db, jobID := openJob(t)
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	const ttl = 2 * time.Second
	step := string(workflow.StepNormalize)

	envs := [][]string{
		claimEnv(db, jobID, step, "worker-a", ttl, now),
		claimEnv(db, jobID, step, "worker-b", ttl, now),
	}
	// Start both processes before waiting so they share one SQLite file.
	outs := spawnHelpers(t, envs)
	parsed := make([]parsedClaim, len(outs))
	for i, out := range outs {
		workerID := []string{"worker-a", "worker-b"}[i]
		if out.err != nil {
			fatalf(t, st, jobID, "helper %s: %v", workerID, out.err)
		}
		c, err := parseClaim(workerID, out.stdout)
		if err != nil {
			fatalf(t, st, jobID, "helper %s: %v", workerID, err)
		}
		parsed[i] = c
	}

	var won, lost []parsedClaim
	for _, c := range parsed {
		if c.lost {
			lost = append(lost, c)
			continue
		}
		won = append(won, c)
	}
	if len(won) != 1 || len(lost) != 1 {
		fatalf(t, st, jobID, "claim wins=%d losses=%d outputs=%s", len(won), len(lost), describeClaims(parsed))
	}
	if won[0].claim.FencingToken != 1 {
		fatalf(t, st, jobID, "winning fencing token = %d, want 1 (%s)", won[0].claim.FencingToken, won[0].raw)
	}
	ev := mustEvents(t, st, jobID)
	if n := countEvents(ev, event.StepLeased, step); n != 1 {
		fatalf(t, st, jobID, "normalize step_leased events = %d, want 1", n)
	}
}

func TestStaleAck(t *testing.T) {
	st, db, jobID := openJob(t)
	t0 := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	const ttl = 2 * time.Second
	step := string(workflow.StepNormalize)

	a := mustClaim(t, st, jobID, claimEnv(db, jobID, step, "worker-a", ttl, t0))
	if a.lost || a.claim.FencingToken != 1 || a.claim.AttemptID == "" {
		fatalf(t, st, jobID, "worker A claim at T = lost:%v token:%d attempt:%q raw:%s", a.lost, a.claim.FencingToken, a.claim.AttemptID, a.raw)
	}

	bEarly := mustClaim(t, st, jobID, claimEnv(db, jobID, step, "worker-b", ttl, t0.Add(500*time.Millisecond)))
	if !bEarly.lost {
		fatalf(t, st, jobID, "worker B claim at T+500ms = %s, want lost", bEarly.raw)
	}

	b := mustClaim(t, st, jobID, claimEnv(db, jobID, step, "worker-b", ttl, t0.Add(2*time.Second)))
	if b.lost || b.claim.FencingToken != 2 || !b.claim.PreviousLeaseExpired || b.claim.AttemptID == "" {
		fatalf(t, st, jobID, "worker B claim at T+2s = lost:%v token:%d expired:%v attempt:%q raw:%s", b.lost, b.claim.FencingToken, b.claim.PreviousLeaseExpired, b.claim.AttemptID, b.raw)
	}

	stale := mustAck(t, st, jobID, ackEnv(db, jobID, step, "worker-a", ttl, t0.Add(2*time.Second), 1, a.claim.AttemptID, "", ""))
	if stale.Won {
		fatalf(t, st, jobID, "worker A stale ack Won=true, want false")
	}
	ev := mustEvents(t, st, jobID)
	if countEvents(ev, event.AckRejected, "") == 0 {
		fatalf(t, st, jobID, "missing ack_rejected after stale ack")
	}
	norm := mustStep(t, st, jobID, step)
	if norm.Status == workflow.StepSucceeded && norm.FencingToken == 1 {
		fatalf(t, st, jobID, "normalize succeeded under fencing token 1: %+v", norm)
	}

	const artifact = "jobs/x/artifacts/normalize.png"
	won := mustAck(t, st, jobID, ackEnv(db, jobID, step, "worker-b", ttl, t0.Add(2*time.Second+100*time.Millisecond), 2, b.claim.AttemptID, artifact, "abc"))
	if !won.Won {
		fatalf(t, st, jobID, "worker B ack Won=false, want true")
	}
	norm = mustStep(t, st, jobID, step)
	if norm.Status != workflow.StepSucceeded || norm.FencingToken != 2 || norm.ResultHash != "abc" {
		fatalf(t, st, jobID, "normalize after ack = status %s token %d hash %q", norm.Status, norm.FencingToken, norm.ResultHash)
	}
	attempts, err := st.ListAttempts(context.Background(), jobID, step)
	if err != nil {
		fatalf(t, st, jobID, "ListAttempts: %v", err)
	}
	if len(attempts) != 2 {
		fatalf(t, st, jobID, "ListAttempts(normalize) = %d, want 2: %+v", len(attempts), attempts)
	}
}

func openJob(t *testing.T) (*store.Store, string, string) {
	t.Helper()
	root := moduleRoot(t)
	sample := filepath.Join(root, "demo", "sample.png")
	if _, err := os.Stat(sample); err != nil {
		t.Fatalf("sample image: %v", err)
	}
	db := filepath.Join(t.TempDir(), "forktrace.db")
	db, err := filepath.Abs(db)
	if err != nil {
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
	return st, db, jobID
}

type parsedClaim struct {
	worker string
	lost   bool
	claim  store.Claim
	raw    string
}

func parseClaim(workerID, stdout string) (parsedClaim, error) {
	raw := strings.TrimSpace(stdout)
	if raw == "lost" {
		return parsedClaim{worker: workerID, lost: true, raw: raw}, nil
	}
	var claim store.Claim
	if err := json.Unmarshal([]byte(raw), &claim); err != nil {
		return parsedClaim{}, fmt.Errorf("parse claim output %q: %w", raw, err)
	}
	return parsedClaim{worker: workerID, claim: claim, raw: raw}, nil
}

func describeClaims(claims []parsedClaim) string {
	parts := make([]string, len(claims))
	for i, c := range claims {
		parts[i] = fmt.Sprintf("%s:%s", c.worker, c.raw)
	}
	return strings.Join(parts, " | ")
}

type helperOut struct {
	stdout string
	stderr string
	err    error
}

func spawnHelpers(t *testing.T, envs [][]string) []helperOut {
	t.Helper()
	cmds := make([]*exec.Cmd, len(envs))
	stdouts := make([]*bytes.Buffer, len(envs))
	stderrs := make([]*bytes.Buffer, len(envs))
	for i, env := range envs {
		cmd := exec.Command(os.Args[0])
		cmd.Env = env
		stdouts[i] = &bytes.Buffer{}
		stderrs[i] = &bytes.Buffer{}
		cmd.Stdout = stdouts[i]
		cmd.Stderr = stderrs[i]
		if err := cmd.Start(); err != nil {
			for j := 0; j < i; j++ {
				_ = cmds[j].Process.Kill()
				_ = cmds[j].Wait()
			}
			t.Fatalf("start helper: %v", err)
		}
		cmds[i] = cmd
	}
	got := make([]helperOut, len(envs))
	for i, cmd := range cmds {
		err := cmd.Wait()
		got[i] = helperOut{stdout: stdouts[i].String(), stderr: stderrs[i].String(), err: err}
		if err != nil {
			got[i].err = fmt.Errorf("%w\nstderr:\n%s\nstdout:\n%s", err, stderrs[i].String(), stdouts[i].String())
		}
	}
	return got
}

func mustClaim(t *testing.T, st *store.Store, jobID string, env []string) parsedClaim {
	t.Helper()
	out := spawnHelpers(t, [][]string{env})[0]
	if out.err != nil {
		fatalf(t, st, jobID, "claim helper: %v", out.err)
	}
	workerID := envValue(env, "FORKTRACE_WORKER")
	parsed, err := parseClaim(workerID, out.stdout)
	if err != nil {
		fatalf(t, st, jobID, "%v", err)
	}
	return parsed
}

func mustAck(t *testing.T, st *store.Store, jobID string, env []string) store.AckResult {
	t.Helper()
	out := spawnHelpers(t, [][]string{env})[0]
	if out.err != nil {
		fatalf(t, st, jobID, "ack helper: %v", out.err)
	}
	var res store.AckResult
	raw := strings.TrimSpace(out.stdout)
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		fatalf(t, st, jobID, "ack json %q: %v", raw, err)
	}
	return res
}

func envValue(env []string, key string) string {
	prefix := key + "="
	for _, e := range env {
		if strings.HasPrefix(e, prefix) {
			return strings.TrimPrefix(e, prefix)
		}
	}
	return ""
}

func claimEnv(db, jobID, step, workerID string, ttl time.Duration, now time.Time) []string {
	return helperEnv(
		"FORKTRACE_HELPER=claim",
		"FORKTRACE_DB="+db,
		"FORKTRACE_JOB="+jobID,
		"FORKTRACE_STEP="+step,
		"FORKTRACE_WORKER="+workerID,
		"FORKTRACE_TTL="+ttl.String(),
		"FORKTRACE_NOW="+strconv.FormatInt(now.UnixMilli(), 10),
	)
}

func ackEnv(db, jobID, step, workerID string, ttl time.Duration, now time.Time, token int64, attempt, artifact, hash string) []string {
	return helperEnv(
		"FORKTRACE_HELPER=ack",
		"FORKTRACE_DB="+db,
		"FORKTRACE_JOB="+jobID,
		"FORKTRACE_STEP="+step,
		"FORKTRACE_WORKER="+workerID,
		"FORKTRACE_TTL="+ttl.String(),
		"FORKTRACE_NOW="+strconv.FormatInt(now.UnixMilli(), 10),
		"FORKTRACE_TOKEN="+strconv.FormatInt(token, 10),
		"FORKTRACE_ATTEMPT="+attempt,
		"FORKTRACE_ARTIFACT="+artifact,
		"FORKTRACE_HASH="+hash,
	)
}

func helperEnv(pairs ...string) []string {
	base := commandEnv()
	env := make([]string, 0, len(base)+len(pairs))
	env = append(env, base...)
	env = append(env, pairs...)
	return env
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
		fatalf(t, st, jobID, "ListSteps: %v", err)
	}
	for _, step := range steps {
		if step.Name == name {
			return step
		}
	}
	fatalf(t, st, jobID, "missing step %s in %+v", name, steps)
	return store.Step{}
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

func eventsJSON(st *store.Store, jobID string) string {
	ev, err := st.ListEvents(context.Background(), jobID)
	if err != nil {
		return fmt.Sprintf("<ListEvents: %v>", err)
	}
	b, err := json.MarshalIndent(ev, "", "  ")
	if err != nil {
		return err.Error()
	}
	return string(b)
}

func fatalf(t *testing.T, st *store.Store, jobID, format string, args ...any) {
	t.Helper()
	t.Fatalf("%s\nevents:\n%s", fmt.Sprintf(format, args...), eventsJSON(st, jobID))
}
