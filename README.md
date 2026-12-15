# Forktrace

[Open the live demo](https://rudhmilaa-forktrace.onrender.com/)

Choose **Start demo job** to launch a real worker. After it exits, choose **Restart worker** to watch a new process verify and adopt the thumbnail. The retry comparison is a simulation. Hosted jobs expire after 30 minutes.

The server may take a moment to wake up. The [original GitHub Pages link](https://rudhmilaa.github.io/forktrace/) redirects here.

Forktrace runs an image job and shows its progress on a timeline. The API process and the worker process are separate. SQLite is the state machine. The filesystem holds the artifacts.

## Run locally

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

## Hosted worker demo

Run `docker build -t forktrace .`, then `docker run --rm -p 10000:10000 forktrace`. Open http://localhost:10000/ or test the server with `python3 scripts/check_live.py http://localhost:10000`. The container serves the UI, API and actual worker processes. The Render blueprint selects the free instance plan.

Hosted jobs use independent SQLite files and scratch directories. Restart a specific job with POST /api/jobs/{id}/restart. Treat its random ID as a private access link. The demo accepts only the bundled image. Jobs expire after 30 minutes, with cleanup on the next start. Instance replacement clears state. The local CLI retains its normal persistent store and supports the original restart endpoint.
