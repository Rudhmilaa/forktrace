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
