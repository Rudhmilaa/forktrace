# State machine and crash recovery

`image_v1` has three steps, in order: `normalize`, `thumbnail`, `manifest`. A step can be claimed only when every earlier step is `succeeded`.

A step is `pending`, `leased`, `succeeded`, or `failed`. There is no `expired` status. A lease is claimable when it is `pending`, or when it is `leased` and `lease_expires_at <= now`. Each successful claim increments that step's fencing token and opens a new attempt. The ack updates the step only when the status is still `leased`, the fencing token and attempt id match, and `lease_expires_at > now`. That update and its `step_completed` event commit in one SQLite transaction. The manifest ack also writes `job_completed` in that same transaction. A lost ack changes nothing and then appends `ack_rejected`, which is evidence, not authority.

The demo crash point is `thumbnail_published`. The worker has linked `jobs/{jobID}/artifacts/thumbnail.png` and fsynced the file and its directory, then the process exits 75 before the ack transaction. Normalize is already acknowledged. The thumbnail row stays `leased`.

## What is guaranteed

Through the store API, on one machine:

- A claim or ack and the events that belong to it commit together, or not at all.
- Two workers cannot both hold a live lease on the same step. The loser of `BEGIN IMMEDIATE` plus the conditional update changes zero rows.
- A stale fencing token cannot acknowledge a step, including after the lease time has passed.
- The stable artifact name is deterministic and shared by every attempt of that step. Publication is a link from a completed temp file. Link does not overwrite, so a later attempt does not replace bytes that are already at the stable key.
- Recovery adopts a file only after validation: a PNG decodes, or the manifest parses and its hashes are 64 hex characters. The completion event stores the sha256 of those bytes.
- Simulated forks are written only to `forks`, `fork_runs`, and `fork_events`. The worker never reads those tables, and a fork does not insert into `events` or create a file.

## What is not guaranteed

SQLite and the filesystem are not one atomic commit. That gap is the crash window the demo shows: the file can exist while the step is still unacknowledged. A crash during the link itself can leave no stable file, or a temp file under `tmp/`. Temps are not artifacts. Recovery recomputes when the stable file is missing or fails validation. An invalid file is renamed aside and replaced; that path is not what the demo exercises.

The controller records `worker_exited` after it sees a non-zero process exit. That event does not change the step row and does not cancel the lease. Ownership changes only when the lease time passes and a new claim wins a new fencing token. Revoking the lease when a supervisor sees a process die would recover faster, and it would make correctness depend on one parent's view of a pid. The demo waits out the remaining lease instead. The lease TTL is 4 seconds in the demo and is a single shot: a step that runs longer than its TTL cannot ack.

The fencing checks apply to callers of the store API. A process with raw SQL access can bypass them. Lease comparisons use the local clock in a fixed text format. This is not a distributed consensus protocol. The image steps are idempotent given the stable key and validation; the prototype does not claim exactly-once effects for any other kind of work.

## Evidence

| Fact | Where it comes from |
| --- | --- |
| `job_created`, `step_leased`, `step_completed`, `job_completed`, `ack_rejected` | The SQLite transaction that made the transition. Source `api` or `worker`. |
| `worker_exited` | The parent that waited on the worker. Source `controller`. The API supervisor writes it. The crash test writes it with the same function after it sees exit 75. |
| Outstanding lease, artifact present, observed hash | The live step row plus a stat and hash of the stable path. Not an event, and not an ack. |
| Fixed and exponential schedules | `fork_events`, `simulated = 1`. Source `simulator`. |

## Counterfactual

`Compare` keeps the real events with `seq <= afterSeq` and simulates retries of that event's step. Work duration is modeled as 0, so elapsed time is only backoff. Seed 42 fails the first two attempts and succeeds on the third: fixed backoff elapses 2000 ms, exponential elapses 3000 ms. Seed 7 fails once and succeeds on the second attempt, so both policies elapse 1000 ms. The same history, policy, and seed produce the same schedule.
