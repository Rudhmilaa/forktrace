# Forktrace

Forktrace is a local durable workflow runner and a timeline for one image job. The API process and the worker process are separate. SQLite is the state machine. The filesystem holds the artifacts.

## Run the demo

From the repository root, with Go and Node installed:

```bash
go build -o ./bin/forktrace ./cmd/forktrace
cd web && npm ci && npm run build && cd ..
./bin/forktrace api --addr 127.0.0.1:8787 --db .forktrace/forktrace.db --scratch .forktrace --demo-input demo/sample.png --web web/dist
```

Open http://127.0.0.1:8787/ and use only the bundled `demo/sample.png`. Scratch stays under `.forktrace/`.

1. Click **Start demo job**. The worker normalizes the image, links `thumbnail.png`, and exits 75 before the thumbnail ack. The API stays up.
2. The timeline shows `worker_exited` from the controller and an **Outstanding lease** band. That band is the step row plus a filesystem stat. It is not a step acknowledgment.
3. Click **Restart worker**. After the lease time passes, the new worker validates the existing thumbnail, acks it with `adopted: true`, and finishes the manifest.
4. Select the first thumbnail `step_leased` event. **Compare retry policies** with seed 42, then seed 7. The panel is simulated. It does not schedule a worker or write an artifact.

The state machine and the limits of the guarantee are in [docs/guarantees.md](docs/guarantees.md).

## Tests

```bash
go test ./...
```

## Browser walkthrough

[Open the interactive demo](https://rudhmilaa.github.io/forktrace/). Each deployment starts a temporary local API, captures the crash and recovery of a real job, verifies thumbnail adoption and exports its timeline and artifacts. The public page replays those two states. It runs the Go retry simulator in WebAssembly for the selected step and seed. No visitor can start a process on the host.

To build the walkthrough locally, run `bash scripts/build-demo.sh` with Go and Python 3, then `cd web && npm ci && npm run build -- --mode pages --base /forktrace/`.

## Hosted worker demo

Run `docker build -t forktrace .`, then `docker run --rm -p 10000:10000 forktrace`. Open http://localhost:10000/ or test the server with `python3 scripts/check_live.py http://localhost:10000`. The container serves the UI, API and actual worker processes. The Render blueprint selects the free instance plan.

Hosted jobs use independent SQLite files and scratch directories. Restart a specific job with POST /api/jobs/{id}/restart. Treat its random ID as a private access link. The demo accepts only the bundled image. Jobs expire after 30 minutes, with cleanup on the next start. Instance replacement clears state. The local CLI retains its normal persistent store and supports the original restart endpoint.
