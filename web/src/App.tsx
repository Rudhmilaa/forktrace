import { compare, pages, readRun } from "./replay";
import { useEffect, useState } from "react";
import { createFork, getTimeline, restartDemo, startDemo } from "./api";
import ForkCompare from "./components/ForkCompare";
import Inspector from "./components/Inspector";
import TimelinePane from "./components/TimelinePane";
import counterfactual from "./fixtures/counterfactual.json";
import crashRecovery from "./fixtures/crashRecovery.json";
import crashWindow from "./fixtures/crashWindow.json";
import type { ForkView, Timeline } from "./types";

type ViewMode = "empty" | "live" | "fixture";

const sampleCrash = crashWindow as unknown as Timeline;
const sampleRecovery = crashRecovery as unknown as Timeline;
const sampleFork = counterfactual as unknown as ForkView;

function messageOf(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

export default function App() {
  const [mode, setMode] = useState<ViewMode>("empty");
  const [jobId, setJobId] = useState<string | null>(null);
  const [timeline, setTimeline] = useState<Timeline | null>(null);
  const [error, setError] = useState("");
  const [starting, setStarting] = useState(false);
  const [selectedSeq, setSelectedSeq] = useState<number | null>(null);
  const [seed, setSeed] = useState("42");
  const [fork, setFork] = useState<ForkView | null>(null);
  const [forkNote, setForkNote] = useState("");
  const [forkError, setForkError] = useState("");

  useEffect(() => {
    if (pages || mode !== "live" || !jobId) return;
    let cancelled = false;
    let timer: number | undefined;

    const poll = async () => {
      try {
        const next = await getTimeline(jobId);
        if (cancelled) return;
        setTimeline(next);
        setError("");
        if (next.job.status === "completed" || next.job.status === "failed") return;
        timer = window.setTimeout(poll, 400);
      } catch (err) {
        if (cancelled) return;
        setError(messageOf(err));
        if (messageOf(err).includes("Job expired")) {
          setJobId(null);
          setMode("empty");
          setTimeline(null);
          return;
        }
        timer = window.setTimeout(poll, 400);
      }
    };

    void poll();
    return () => {
      cancelled = true;
      if (timer !== undefined) window.clearTimeout(timer);
    };
  }, [mode, jobId]);

  const liveActive =
    mode === "live" &&
    jobId !== null &&
    (timeline === null || timeline.job.status === "pending" || timeline.job.status === "running");

  const selected = timeline?.events.find((event) => event.seq === selectedSeq) ?? null;
  const matchedStep = selected?.step
    ? timeline?.steps.find((step) => step.name === selected.step)
    : undefined;
  const canRestart =
    mode === "live" &&
    timeline?.job.status === "running" &&
    timeline.events.some((event) => event.type === "worker_exited");

  function clearFork() {
    setFork(null);
    setForkNote("");
    setForkError("");
  }

  async function onStart() {
    setError("");
    clearFork();
    setStarting(true);
    try {
      if (pages) {
        const run = await readRun("crash");
        setTimeline(run);
        setMode("live");
        setJobId(run.job.id);
        setSelectedSeq(run.events.find(e => e.step === "thumbnail" && e.type === "step_leased")?.seq ?? null);
        return;
      }
      const started = await startDemo();
      setSelectedSeq(null);
      setTimeline(null);
      setMode("live");
      setJobId(started.job_id);
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setStarting(false);
    }
  }

  async function onRestart() {
    setError("");
    try {
      if (pages) {
        setTimeline(await readRun("done"));
        return;
      }
      if (jobId) await restartDemo(jobId);
    } catch (err) {
      setError(messageOf(err));
    }
  }

  function showFixture(next: Timeline) {
    setMode("fixture");
    setJobId(null);
    setTimeline(next);
    setSelectedSeq(null);
    setError("");
    clearFork();
  }

  function onSelect(seq: number) {
    setSelectedSeq(seq);
    clearFork();
  }

  async function onCompare() {
    if (!timeline || !selected?.step) return;
    const seedNum = Number(seed);
    if (!/^\d+$/.test(seed) || !Number.isSafeInteger(seedNum)) {
      setFork(null);
      setForkNote("");
      setForkError("Enter a whole number from 0 to 9007199254740991.");
      return;
    }
    setForkError("");
    setForkNote("");
    if (mode === "fixture") {
      if (selected.seq === 4 && seedNum === 42) {
        setFork(sampleFork);
        return;
      }
      setFork(null);
      setForkNote("Only the live API computes other seeds.");
      return;
    }
    const id = timeline.job.id;
    try {
      if (pages) setForkNote("Running the Go simulator…");
      setFork(pages ? await compare(timeline, selected.seq, seedNum) : await createFork(id, selected.seq, seedNum));
      setForkNote("");
    } catch (err) {
      setFork(null);
      setForkNote("");
      setForkError(messageOf(err));
    }
  }

  const startDisabled = starting || liveActive;

  return (
    <div className="app">
      <header className="top">
        <div>
          <h1 className="wordmark">Forktrace</h1>
          {timeline && mode === "live" && (
            <p className="subtitle mono">{timeline.job.id}</p>
          )}
        </div>
        <div className="actions">
          <div className="live-actions">
            <button type="button" className="primary" disabled={startDisabled} onClick={() => void onStart()}>
              {pages ? "Replay crash" : "Start demo job"}
            </button>
            <button type="button" className="restart" disabled={!canRestart} onClick={() => void onRestart()}>
              {pages ? "Replay worker restart" : "Restart worker"}
            </button>
          </div>
          {!pages && <div className="fixture-actions">
            <button type="button" className="text-btn" onClick={() => showFixture(sampleCrash)}>
              Preview sample crash
            </button>
            <button type="button" className="text-btn" onClick={() => showFixture(sampleRecovery)}>
              Preview recovered history
            </button>
          </div>}
        </div>
      </header>
      {pages && <p className="banner">Recorded worker run · Replay the crash, restart the worker in the recording, then try seeds 42 and 7. Retry policies run live in your browser.</p>}
      {mode === "fixture" && <p className="banner">Sample fixture. Not a live worker.</p>}
      {error && <p className="error-banner">{error}</p>}
      <div className="workspace">
        <TimelinePane
          timeline={timeline}
          loading={mode === "live" && timeline === null}
          selectedSeq={selectedSeq}
          onSelect={onSelect}
          onStart={() => void onStart()}
          startDisabled={startDisabled}
        />
        <div className="rail">
          <Inspector
            mode={mode}
            timeline={timeline}
            selected={selected}
            step={matchedStep}
            seed={seed}
            onSeed={setSeed}
            onCompare={() => void onCompare()}
            canCompare={Boolean(selected?.step)}
            forkError={forkError}
          />
          <ForkCompare fork={fork} note={forkNote} />
        </div>
      </div>
    </div>
  );
}
