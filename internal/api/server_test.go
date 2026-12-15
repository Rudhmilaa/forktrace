package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"forktrace/internal/api"
	"forktrace/internal/event"
	"forktrace/internal/store"
	"forktrace/internal/workflow"
)

func TestHealthTimelineForkAndStatic(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "api.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	scratch := filepath.Join(dir, "scratch")
	web := filepath.Join(dir, "web")
	if err := os.MkdirAll(web, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(web, "index.html"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := api.New(api.Config{
		Addr:     "127.0.0.1:0",
		Store:    st,
		DBPath:   filepath.Join(dir, "api.db"),
		Scratch:  scratch,
		WebDir:   web,
		LeaseTTL: time.Second,
		Bin:      "unused",
	})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	res, err := http.Get(ts.URL + "/api/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("health status %d", res.StatusCode)
	}
	var health map[string]bool
	if err := json.NewDecoder(res.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	if !health["ok"] {
		t.Fatalf("health = %+v", health)
	}

	page, err := http.Get(ts.URL + "/index.html")
	if err != nil {
		t.Fatal(err)
	}
	defer page.Body.Close()
	if page.StatusCode != http.StatusOK {
		t.Fatalf("static status %d", page.StatusCode)
	}

	restart, err := http.Post(ts.URL+"/api/demo/restart", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restart.Body.Close()
	if restart.StatusCode != http.StatusConflict {
		t.Fatalf("restart status %d", restart.StatusCode)
	}

	now := time.Now().Add(time.Minute)
	if err := st.CreateJob(context.Background(), store.Job{
		ID: "job_api", Workflow: workflow.NameImageV1, InputKey: "/tmp/in.png", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	claim, ok, err := st.Claim(context.Background(), "job_api", "normalize", "worker-a", time.Minute, time.Now())
	if err != nil || !ok {
		t.Fatalf("claim ok=%v err=%v", ok, err)
	}
	timelineRes, err := http.Get(ts.URL + "/api/jobs/job_api/timeline")
	if err != nil {
		t.Fatal(err)
	}
	defer timelineRes.Body.Close()
	var timeline api.Timeline
	if err := json.NewDecoder(timelineRes.Body).Decode(&timeline); err != nil {
		t.Fatal(err)
	}
	if timeline.Live.OutstandingLease == nil {
		t.Fatal("missing outstanding lease")
	}
	lease := timeline.Live.OutstandingLease
	if lease.Step != "normalize" || lease.Acknowledged || lease.Evidence != api.EvidenceLiveLease || lease.Expired {
		t.Fatalf("lease = %+v", lease)
	}
	if lease.ArtifactKey != "jobs/job_api/artifacts/normalize.png" || lease.ArtifactPresent {
		t.Fatalf("lease artifact = %+v", lease)
	}
	if lease.FencingToken != claim.FencingToken {
		t.Fatalf("token = %d", lease.FencingToken)
	}

	missing, err := http.Get(ts.URL + "/api/jobs/job_api/artifacts/normalize")
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Body.Close()
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("artifact status %d", missing.StatusCode)
	}

	forkRes, err := http.Post(ts.URL+"/api/jobs/job_api/forks", "application/json", bytes.NewBufferString(`{"after_seq":1}`))
	if err != nil {
		t.Fatal(err)
	}
	defer forkRes.Body.Close()
	if forkRes.StatusCode != http.StatusBadRequest {
		t.Fatalf("fork status %d", forkRes.StatusCode)
	}
	events, err := st.ListEvents(context.Background(), "job_api")
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range events {
		if ev.Source == event.SourceSimulator || ev.Simulated {
			t.Fatalf("fork wrote a real event: %+v", ev)
		}
	}
	if _, err := os.Stat(filepath.Join(scratch, "jobs", "job_api", "artifacts")); !os.IsNotExist(err) {
		t.Fatalf("fork created an artifact dir: %v", err)
	}
}
