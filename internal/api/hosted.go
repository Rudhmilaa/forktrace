package api

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"forktrace/internal/store"
)

// One temporary database per public job. The unguessable job URL is the
// capability to inspect and restart it. Local CLI use keeps its shared database.
type hostedJob struct {
	server                    *Server
	expires                   time.Time
	requests, restarts, forks int
}

type hostedPool struct {
	mu     sync.Mutex
	jobs   map[string]*hostedJob
	config Config
}

func (s *Server) hostedHandler() http.Handler {
	p := &hostedPool{jobs: make(map[string]*hostedJob), config: s.Config}
	p.config.workerSlots = make(chan struct{}, 4)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.health)
	mux.HandleFunc("POST /api/demo/start", p.start)
	mux.HandleFunc("POST /api/jobs/{id}/restart", p.dispatch)
	mux.HandleFunc("GET /api/jobs/{id}/timeline", p.dispatch)
	mux.HandleFunc("GET /api/jobs/{id}/artifacts/{step}", p.dispatch)
	mux.HandleFunc("POST /api/jobs/{id}/forks", p.dispatch)
	mux.HandleFunc("/api/", http.NotFound)
	mux.Handle("/", http.FileServer(http.Dir(s.Config.WebDir)))
	return mux
}

func (p *hostedPool) start(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for key, j := range p.jobs {
		if j.requests == 0 && now.After(j.expires) && !j.server.running.Load() {
			j.server.Config.Store.Close()
			os.RemoveAll(j.server.Config.Scratch)
			delete(p.jobs, key)
		}
	}
	if len(p.jobs) >= 128 {
		http.Error(w, "Demo capacity reached. Try again later.", http.StatusServiceUnavailable)
		return
	}
	cfg := p.config
	dir, err := os.MkdirTemp(cfg.Scratch, "run-")
	if err != nil {
		http.Error(w, "Scratch unavailable", 500)
		return
	}
	cfg.Scratch = dir
	cfg.DBPath = filepath.Join(dir, "job.db")
	cfg.Store, err = store.Open(cfg.DBPath)
	if err != nil {
		os.RemoveAll(dir)
		http.Error(w, "Storage unavailable", 500)
		return
	}
	var token [16]byte
	rand.Read(token[:])
	key := "job_" + hex.EncodeToString(token[:])
	server := New(cfg)
	if server.startJob(w, r, key) {
		p.jobs[key] = &hostedJob{server: server, expires: now.Add(30 * time.Minute)}
	} else {
		cfg.Store.Close()
		os.RemoveAll(dir)
	}
}

func (p *hostedPool) dispatch(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	j := p.jobs[r.PathValue("id")]
	if j == nil || time.Now().After(j.expires) {
		p.mu.Unlock()
		http.Error(w, "Job expired. Start a new demo job.", http.StatusNotFound)
		return
	}
	action := filepath.Base(r.Pattern)
	if action == "restart" {
		if j.restarts >= 3 || j.server.running.Load() {
			p.mu.Unlock()
			http.Error(w, "Worker already running or restart limit reached", http.StatusConflict)
			return
		}
		j.restarts++
	}
	if action == "forks" {
		if j.forks >= 100 {
			p.mu.Unlock()
			http.Error(w, "Comparison limit reached", http.StatusTooManyRequests)
			return
		}
		j.forks++
	}
	j.requests++
	p.mu.Unlock()
	defer func() { p.mu.Lock(); j.requests--; p.mu.Unlock() }()
	w.Header().Set("Cache-Control", "no-store")
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	switch action {
	case "restart":
		j.server.restartDemo(w, r)
	case "timeline":
		j.server.timeline(w, r)
	case "forks":
		j.server.fork(w, r)
	default:
		j.server.artifact(w, r)
	}
}
