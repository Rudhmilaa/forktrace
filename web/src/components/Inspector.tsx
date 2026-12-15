import { useEffect, useState } from "react";
import { artifactURL } from "../api";
import { eventFields, evidenceLabel, formatValue, isMonoField } from "../format";
import type { Event, Step, Timeline } from "../types";

type ViewMode = "empty" | "live" | "fixture";

function ArtifactPreview({
  mode,
  jobId,
  step,
  updatedAt,
}: {
  mode: ViewMode;
  jobId: string | null;
  step: string | undefined;
  updatedAt: string;
}) {
  const [manifest, setManifest] = useState("");
  const [manifestError, setManifestError] = useState("");

  useEffect(() => {
    if (mode !== "live" || !jobId || step !== "manifest") {
      return;
    }
    const controller = new AbortController();
    setManifest("");
    setManifestError("");
    const url = artifactURL(jobId, step);
    fetch(url, { signal: controller.signal })
      .then(async (res) => {
        const text = await res.text();
        if (!res.ok) throw new Error(text.trim() || `${res.status} ${res.statusText}`);
        try {
          return JSON.stringify(JSON.parse(text), null, 2);
        } catch {
          return text;
        }
      })
      .then((text) => {
        if (!controller.signal.aborted) setManifest(text);
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return;
        setManifestError(err instanceof Error ? err.message : String(err));
      });
    return () => controller.abort();
  }, [mode, jobId, step, updatedAt]);

  if (mode !== "live" || !jobId || !step) return null;
  if (step === "normalize" || step === "thumbnail") {
    return (
      <figure className="preview">
        <figcaption>{step}</figcaption>
        <img src={artifactURL(jobId, step)} alt={`${step} artifact`} />
      </figure>
    );
  }
  if (step === "manifest") {
    return (
      <div className="preview">
        <h3>manifest</h3>
        {manifestError ? (
          <p className="error-text">{manifestError}</p>
        ) : (
          <pre className="payload">{manifest || "Loading manifest…"}</pre>
        )}
      </div>
    );
  }
  return null;
}

export default function Inspector({
  mode,
  timeline,
  selected,
  step,
  seed,
  onSeed,
  onCompare,
  canCompare,
  forkError,
}: {
  mode: ViewMode;
  timeline: Timeline | null;
  selected: Event | null;
  step: Step | undefined;
  seed: string;
  onSeed: (value: string) => void;
  onCompare: () => void;
  canCompare: boolean;
  forkError: string;
}) {
  const verified = step?.verified === true;
  const stepTone = step && (step.adopted || step.status === "succeeded") ? "good" : "";

  return (
    <section className="panel inspector">
      <div className="inspector-scroll">
      <h2>Inspector</h2>
      {!timeline || !selected ? (
        <p className="muted">Select an event.</p>
      ) : (
        <>
          <dl className="fields">
            {eventFields(selected).map(([key, value]) => (
              <div key={key}>
                <dt>{key}</dt>
                <dd className={isMonoField(key) ? "mono" : undefined}>{formatValue(value)}</dd>
              </div>
            ))}
            <div>
              <dt>evidence</dt>
              <dd className={selected.source === "simulator" ? "sim-text" : undefined}>
                {evidenceLabel(selected.source)}
              </dd>
            </div>
          </dl>
          <h3>payload</h3>
          <pre className="payload">{JSON.stringify(selected.payload ?? null, null, 2)}</pre>
          <h3>step</h3>
          {step ? (
            <>
              <p className={stepTone}>
                {step.name} · {step.status} · verified {String(step.verified)}
                {step.adopted ? " · adopted" : ""}
              </p>
              {verified && <p className="good">SHA-256 matches the file</p>}
            </>
          ) : (
            <p className="muted">This event has no matching step.</p>
          )}
          <ArtifactPreview
            mode={mode}
            jobId={timeline.job.id}
            step={selected.step}
            updatedAt={timeline.job.updated_at}
          />
        </>
      )}
      </div>
      <div className="fork-controls">
        <label htmlFor="seed">Seed</label>
        <input
          id="seed"
          type="number"
          min={0}
          step={1}
          value={seed}
          spellCheck={false}
          onChange={(event) => onSeed(event.target.value)}
        />
        <button type="button" className="restart" disabled={!canCompare} onClick={onCompare}>
          Compare retry policies
        </button>
        {forkError && <p className="error-text">{forkError}</p>}
      </div>
    </section>
  );
}
