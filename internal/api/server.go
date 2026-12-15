package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"forktrace/internal/id"
	"forktrace/internal/imagepipe"
	"forktrace/internal/simulate"
	"forktrace/internal/store"
	"forktrace/internal/supervisor"
	"forktrace/internal/workflow"
)

var ErrNotImplemented = errors.New("api not implemented")

type Config struct {
	workerSlots chan struct{}
	Hosted      bool
	Addr        string
	Store       *store.Store
	DBPath      string
	Scratch     string
	DemoInput   string
	WebDir      string
	LeaseTTL    time.Duration
	Bin         string
}

type Server struct {
	running atomic.Bool
	Config  Config
}

func New(cfg Config) *Server {
	return &Server{Config: cfg}
}

func (s *Server) Handler() http.Handler {
	if s.Config.Hosted {
		return s.hostedHandler()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.health)
	mux.HandleFunc("POST /api/demo/start", s.startDemo)
	mux.HandleFunc("POST /api/demo/restart", s.restartDemo)
	mux.HandleFunc("POST /api/jobs/{id}/restart", s.restartDemo)
	mux.HandleFunc("GET /api/jobs/{id}/timeline", s.timeline)
	mux.HandleFunc("GET /api/jobs/{id}/artifacts/{step}", s.artifact)
	mux.HandleFunc("POST /api/jobs/{id}/forks", s.fork)
	if info, err := os.Stat(s.Config.WebDir); err == nil && info.IsDir() {
		mux.Handle("/", http.FileServer(http.Dir(s.Config.WebDir)))
	}
	return mux
}

func (s *Server) ListenAndServe() error {
	if err := os.MkdirAll(s.Config.Scratch, 0o755); err != nil {
		return err
	}
	server := &http.Server{Addr: s.Config.Addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	return server.ListenAndServe()
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) startDemo(w http.ResponseWriter, r *http.Request) {
	s.startJob(w, r, id.New("job"))
}

func (s *Server) startJob(w http.ResponseWriter, r *http.Request, jobID string) bool {
	input, err := filepath.Abs(s.Config.DemoInput)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	if _, err := os.Stat(input); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	now := time.Now()

	workerID := id.New("worker")
	err = s.Config.Store.CreateJob(r.Context(), store.Job{
		ID:         jobID,
		Workflow:   workflow.NameImageV1,
		InputKey:   input,
		CrashAfter: workflow.CrashThumbnailPublished,
		CreatedAt:  now,
		UpdatedAt:  now,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return false
	}
	if err := s.spawn(jobID, workerID, workflow.CrashThumbnailPublished); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return false
	}
	writeJSON(w, http.StatusOK, DemoStart{JobID: jobID, WorkerID: workerID, Status: workflow.JobPending})
	return true
}

func (s *Server) restartDemo(w http.ResponseWriter, r *http.Request) {
	var job store.Job
	var ok bool
	var err error
	if requested := r.PathValue("id"); requested != "" {
		job, err = s.Config.Store.GetJob(r.Context(), requested)
		ok = job.Status == workflow.JobRunning
		if errors.Is(err, store.ErrNotFound) {
			err = nil
		}
	} else {
		job, ok, err = s.Config.Store.LatestRunningJob(r.Context())
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		http.Error(w, "no running job", http.StatusConflict)
		return
	}
	workerID := id.New("worker")
	if err := s.spawn(job.ID, workerID, ""); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, DemoStart{JobID: job.ID, WorkerID: workerID, Status: job.Status})
}

func (s *Server) spawn(jobID, workerID, crashAfter string) error {
	ttl := s.Config.LeaseTTL
	if ttl <= 0 {
		ttl = workflow.DemoLeaseTTL
	}
	if s.Config.Hosted && !s.running.CompareAndSwap(false, true) {
		return errors.New("worker already running")
	}
	release := func() {}
	if slots := s.Config.workerSlots; slots != nil {
		select {
		case slots <- struct{}{}:
			release = func() { <-slots }
		default:
			s.running.Store(false)
			return errors.New("all workers are busy, please try again")
		}
	}
	cmd, err := supervisor.Spawn(context.Background(), supervisor.Config{
		Bin:      s.Config.Bin,
		DBPath:   s.Config.DBPath,
		Scratch:  s.Config.Scratch,
		LeaseTTL: ttl,
	}, jobID, workerID, crashAfter, "")
	if err != nil {
		s.running.Store(false)
		release()
		return err
	}
	go func() {
		defer s.running.Store(false)
		defer release()
		if err := supervisor.ObserveExit(context.Background(), s.Config.Store, cmd, jobID, workerID, s.Config.Scratch); err != nil {
			fmt.Fprintf(os.Stderr, "worker %s: %v\n", workerID, err)
		}
	}()
	return nil
}

func (s *Server) timeline(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	job, err := s.Config.Store.GetJob(r.Context(), jobID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	steps, err := s.Config.Store.ListSteps(r.Context(), jobID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	events, err := s.Config.Store.ListEvents(r.Context(), jobID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	now := time.Now()
	view := Timeline{
		Job: JobView{
			ID:         job.ID,
			Status:     job.Status,
			Workflow:   job.Workflow,
			InputKey:   job.InputKey,
			CrashAfter: job.CrashAfter,
			CreatedAt:  workflow.FormatTime(job.CreatedAt),
			UpdatedAt:  workflow.FormatTime(job.UpdatedAt),
		},
		Events: events,
	}
	for _, step := range steps {
		item := StepView{
			Name:          step.Name,
			Status:        step.Status,
			AttemptNumber: step.AttemptNumber,
			AttemptID:     step.AttemptID,
			WorkerID:      step.WorkerID,
			FencingToken:  step.FencingToken,
			ArtifactKey:   step.ArtifactKey,
			ResultHash:    step.ResultHash,
			Adopted:       step.Adopted,
		}
		if step.LeaseExpiresAt != nil {
			item.LeaseExpiresAt = workflow.FormatTime(*step.LeaseExpiresAt)
		}
		if step.Status == workflow.StepSucceeded && step.ResultHash != "" && step.ArtifactKey != "" {
			abs := filepath.Join(s.Config.Scratch, filepath.FromSlash(step.ArtifactKey))
			hash, err := imagepipe.HashFile(abs)
			item.Verified = err == nil && hash == step.ResultHash
		}
		if step.Status == workflow.StepLeased {
			view.Live.OutstandingLease = s.leaseView(jobID, step, now)
		}
		view.Steps = append(view.Steps, item)
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) leaseView(jobID string, step store.Step, now time.Time) *LeaseView {
	abs, rel, err := imagepipe.StablePath(s.Config.Scratch, jobID, step.Name)
	view := &LeaseView{
		Step:          step.Name,
		AttemptNumber: step.AttemptNumber,
		AttemptID:     step.AttemptID,
		WorkerID:      step.WorkerID,
		FencingToken:  step.FencingToken,
		Acknowledged:  false,
		Evidence:      EvidenceLiveLease,
		ArtifactKey:   rel,
	}
	if err == nil {
		if hash, herr := imagepipe.HashFile(abs); herr == nil {
			view.ArtifactPresent = true
			view.ObservedHash = hash
		}
	}
	if step.LeaseExpiresAt != nil {
		view.LeaseExpiresAt = workflow.FormatTime(*step.LeaseExpiresAt)
		view.Expired = !step.LeaseExpiresAt.After(now)
	}
	if step.ArtifactKey != "" {
		view.ArtifactKey = step.ArtifactKey
	}
	return view
}

func (s *Server) artifact(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	step := r.PathValue("step")
	abs, _, err := imagepipe.StablePath(s.Config.Scratch, jobID, step)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	f, err := os.Open(abs)
	if err != nil {
		http.Error(w, "artifact not found", http.StatusNotFound)
		return
	}
	defer f.Close()
	if step == string(workflow.StepManifest) {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "image/png")
	}
	_, _ = io.Copy(w, f)
}

func (s *Server) fork(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	var body struct {
		AfterSeq int64   `json:"after_seq"`
		Seed     *uint64 `json:"seed"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	seed := uint64(42)
	if body.Seed != nil {
		seed = *body.Seed
	}
	events, err := s.Config.Store.ListEvents(r.Context(), jobID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNotFound) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	cmp, err := simulate.Compare(events, body.AfterSeq, seed)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	forkID := id.New("fork")
	rec := store.ForkRecord{
		ID:        forkID,
		JobID:     jobID,
		AfterSeq:  body.AfterSeq,
		Seed:      seed,
		CreatedAt: time.Now(),
		Runs: []store.ForkRunRecord{
			runRecord(cmp.Fixed),
			runRecord(cmp.Exponential),
		},
	}
	if err := s.Config.Store.SaveFork(r.Context(), rec); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, ForkView{
		ForkID:      forkID,
		JobID:       jobID,
		Simulated:   true,
		AfterSeq:    cmp.AfterSeq,
		Seed:        cmp.Seed,
		Step:        cmp.Step,
		Prefix:      cmp.Prefix,
		Fixed:       cmp.Fixed,
		Exponential: cmp.Exponential,
	})
}

func runRecord(run simulate.Run) store.ForkRunRecord {
	rec := store.ForkRunRecord{
		ID:        id.New("run"),
		Policy:    run.Policy,
		ElapsedMs: run.ElapsedMs,
		Attempts:  run.Attempts,
		Succeeded: run.Succeeded,
	}
	for _, ev := range run.Events {
		rec.Events = append(rec.Events, store.ForkEventRecord{
			Seq:           ev.Seq,
			Type:          ev.Type,
			AttemptNumber: ev.AttemptNumber,
			Step:          ev.Step,
			StartMs:       ev.StartMs,
			BackoffMs:     ev.BackoffMs,
		})
	}
	return rec
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
