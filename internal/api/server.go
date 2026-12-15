package api

import (
	"errors"
	"net/http"
	"time"

	"forktrace/internal/store"
)

var ErrNotImplemented = errors.New("api not implemented")

type Config struct {
	Addr      string
	Store     *store.Store
	DBPath    string
	Scratch   string
	DemoInput string
	WebDir    string
	LeaseTTL  time.Duration
	Bin       string
}

type Server struct {
	Config Config
}

func New(cfg Config) *Server {
	return &Server{Config: cfg}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not implemented", http.StatusNotImplemented)
	})
	return mux
}

func (s *Server) ListenAndServe() error {
	return ErrNotImplemented
}
