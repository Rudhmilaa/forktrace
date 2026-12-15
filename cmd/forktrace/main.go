package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"forktrace/internal/api"
	"forktrace/internal/store"
	"forktrace/internal/worker"
	"forktrace/internal/workflow"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "api":
		os.Exit(runAPI(os.Args[2:]))
	case "worker":
		os.Exit(runWorker(os.Args[2:]))
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, "usage: forktrace api|worker [flags]\n")
}

func runAPI(args []string) int {
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	hosted := fs.Bool("hosted", false, "isolate public jobs in temporary databases")
	addr := fs.String("addr", "127.0.0.1:8787", "listen address")
	dbPath := fs.String("db", ".forktrace/forktrace.db", "sqlite path")
	scratch := fs.String("scratch", ".forktrace", "artifact scratch directory")
	demoInput := fs.String("demo-input", "demo/sample.png", "bundled demo image")
	webDir := fs.String("web", "web/dist", "built frontend directory")
	lease := fs.Duration("lease-ttl", workflow.DemoLeaseTTL, "step lease ttl")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	st, err := store.Open(*dbPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer st.Close()
	bin, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	srv := api.New(api.Config{
		Hosted:    *hosted,
		Addr:      *addr,
		Store:     st,
		DBPath:    *dbPath,
		Scratch:   *scratch,
		DemoInput: *demoInput,
		WebDir:    *webDir,
		LeaseTTL:  *lease,
		Bin:       bin,
	})
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func runWorker(args []string) int {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	dbPath := fs.String("db", "", "sqlite path")
	scratch := fs.String("scratch", "", "artifact scratch directory")
	lease := fs.Duration("lease-ttl", workflow.DemoLeaseTTL, "step lease ttl")
	poll := fs.Duration("poll", 200*time.Millisecond, "idle poll interval")
	jobID := fs.String("job", "", "only run this job")
	crash := fs.String("crash-after", os.Getenv("FORKTRACE_CRASH_AFTER"), "injected crash point")
	block := fs.String("block-after-claim", "", "after a claim, create this file and wait until it is removed")
	once := fs.Bool("once", false, "exit after one claim attempt")
	maxIdle := fs.Duration("max-idle", 0, "exit after this long with nothing to claim; 0 polls until the job finishes or the process is stopped")
	workerID := fs.String("worker-id", "", "worker id (default worker-<pid>)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *dbPath == "" || *scratch == "" {
		fmt.Fprintln(os.Stderr, "worker requires --db and --scratch")
		return 2
	}
	id := *workerID
	if id == "" {
		id = fmt.Sprintf("worker-%d", os.Getpid())
	}
	err := worker.Run(context.Background(), worker.Config{
		DBPath:              *dbPath,
		Scratch:             *scratch,
		WorkerID:            id,
		LeaseTTL:            *lease,
		PollInterval:        *poll,
		CrashAfter:          *crash,
		JobID:               *jobID,
		BlockAfterClaimFile: *block,
		MaxIdle:             *maxIdle,
		Once:                *once,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
