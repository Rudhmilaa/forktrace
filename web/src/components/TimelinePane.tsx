import { useEffect, useState } from "react";
import { evidenceLabel, isAdopted } from "../format";
import type { Event, OutstandingLease, Timeline } from "../types";

function eventClass(event: Event, selected: boolean): string {
  const names = ["row"];
  if (selected) names.push("selected");
  if (event.type === "worker_exited") names.push("is-exit");
  if (event.type === "step_completed" || event.type === "job_completed" || isAdopted(event.payload)) {
    names.push("is-done");
  }
  if (event.simulated || event.source === "simulator") names.push("is-sim");
  return names.join(" ");
}

function LeaseBand({
  lease,
  crashed,
}: {
  lease: OutstandingLease;
  crashed: boolean;
}) {
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, []);

  const expires = Date.parse(lease.lease_expires_at);
  const remainingMs = Number.isNaN(expires) ? null : expires - now;
  const seconds = remainingMs != null && remainingMs > 0 ? Math.ceil(remainingMs / 1000) : 0;

  return (
    <section className="lease" aria-label="Outstanding lease">
      <h2>Outstanding lease</h2>
      <dl>
        <div>
          <dt>attempt</dt>
          <dd className="mono">{lease.attempt_number}</dd>
        </div>
        <div>
          <dt>worker</dt>
          <dd className="mono">{lease.worker_id}</dd>
        </div>
        <div>
          <dt>fencing token</dt>
          <dd className="mono">{lease.fencing_token}</dd>
        </div>
        <div>
          <dt>expiry</dt>
          <dd className="mono">{lease.lease_expires_at}</dd>
        </div>
        <div>
          <dt>artifact key</dt>
          <dd className="mono">{lease.artifact_key || "—"}</dd>
        </div>
        <div>
          <dt>observed hash</dt>
          <dd className="mono">{lease.observed_hash || "—"}</dd>
        </div>
        <div>
          <dt>acknowledged</dt>
          <dd className="mono">{String(lease.acknowledged)}</dd>
        </div>
        <div>
          <dt>evidence</dt>
          <dd>{lease.evidence}</dd>
        </div>
      </dl>
      {remainingMs != null &&
        (remainingMs > 0 ? (
          <p className="lease-clock" role="status">
            Lease remaining: {seconds}s
          </p>
        ) : (
          <p className="lease-clock" role="status">
            The lease has expired and recovery can claim it.
          </p>
        ))}
      {crashed && (
        <p className="crash-window">
          Crash window: the artifact is on disk, the step is not acknowledged, and the lease is still outstanding.
        </p>
      )}
    </section>
  );
}

function EventRow({
  event,
  selected,
  onSelect,
}: {
  event: Event;
  selected: boolean;
  onSelect: (seq: number) => void;
}) {
  const evidenceClass = event.source === "simulator" || event.simulated ? "evidence sim" : "evidence";
  return (
    <button
      type="button"
      className={eventClass(event, selected)}
      aria-pressed={selected}
      onClick={() => onSelect(event.seq)}
    >
      <span className="row-top">
        <span className="mono seq">{event.seq}</span>
        <span className="etype">{event.type}</span>
        {isAdopted(event.payload) && <span className="tag adopted">adopted</span>}
        <span className={evidenceClass}>{evidenceLabel(event.source)}</span>
      </span>
      <span className="row-meta">
        <span>
          <span className="k">attempt</span>{" "}
          <span className="mono">{event.attempt_number ?? "—"}</span>
        </span>
        <span>
          <span className="k">step</span> {event.step ?? "—"}
        </span>
        <span>
          <span className="k">worker</span> <span className="mono">{event.worker_id ?? "—"}</span>
        </span>
      </span>
      <span className="row-line">
        <span className="k">lease</span> <span className="mono">{event.lease_expires_at ?? "—"}</span>
      </span>
      <span className="row-line">
        <span className="k">artifact</span> <span className="mono">{event.artifact_key ?? "—"}</span>
      </span>
      <span className="row-line">
        <span className="k">hash</span> <span className="mono">{event.result_hash ?? "—"}</span>
      </span>
    </button>
  );
}

export default function TimelinePane({
  timeline,
  loading,
  selectedSeq,
  onSelect,
  onStart,
  startDisabled,
}: {
  timeline: Timeline | null;
  loading: boolean;
  selectedSeq: number | null;
  onSelect: (seq: number) => void;
  onStart: () => void;
  startDisabled: boolean;
}) {
  if (!timeline) {
    return (
      <section className="panel timeline">
        <div className="empty">
          {loading ? (
            <p className="muted">Loading timeline…</p>
          ) : (
            <>
              <p>The worker publishes a thumbnail, then exits before acknowledging it.</p>
              <p>The API stays up.</p>
              <button type="button" className="primary" disabled={startDisabled} onClick={onStart}>
                {import.meta.env.MODE === "pages" ? "Replay crash" : "Start demo job"}
              </button>
            </>
          )}
        </div>
      </section>
    );
  }

  const events = [...timeline.events].sort((a, b) => a.seq - b.seq);
  const crashed = events.some((event) => event.type === "worker_exited");
  const lease = timeline.live?.outstanding_lease ?? null;
  const statusClass =
    timeline.job.status === "completed"
      ? "status good"
      : timeline.job.status === "failed"
        ? "status bad"
        : timeline.job.status === "running" && lease
          ? "status lease"
          : "status";

  return (
    <section className="panel timeline">
      <header className="jobhead">
        <span className={statusClass}>{timeline.job.status}</span>
        <span className="mono">{timeline.job.id}</span>
        <span className="muted">{timeline.job.workflow}</span>
        {timeline.job.crash_after && <span className="muted">crash after {timeline.job.crash_after}</span>}
      </header>
      {lease && <LeaseBand lease={lease} crashed={crashed} />}
      <h2 className="section-label">Events</h2>
      <div className="rows">
        {events.map((event) => (
          <EventRow
            key={event.seq}
            event={event}
            selected={event.seq === selectedSeq}
            onSelect={onSelect}
          />
        ))}
      </div>
    </section>
  );
}
