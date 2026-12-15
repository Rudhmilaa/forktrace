import type { ForkView, Timeline } from "./types";

export const pages = import.meta.env.MODE === "pages";
export const replayBase = import.meta.env.BASE_URL + "replay/";

export async function readRun(stage: "crash" | "done"): Promise<Timeline> {
  const res = await fetch(replayBase + stage + ".json");
  if (!res.ok) throw new Error("Could not load this recording. Please retry.");
  return res.json();
}

declare global {
  interface Window {
    Go: new () => { importObject: WebAssembly.Imports; run(instance: WebAssembly.Instance): Promise<void> };
    compareRetry(events: string, seq: number, seed: number): string | null;
  }
}

let ready: Promise<void> | undefined;
async function boot() {
  await new Promise<void>((resolve, reject) => {
    const script = document.createElement("script");
    script.onload = () => resolve();
    script.onerror = () => reject(new Error("Could not load the Go runtime."));
    script.src = replayBase + "wasm_exec.js";
    document.head.append(script);
  });
  const go = new window.Go();
  const response = await fetch(replayBase + "retry.wasm");
  if (!response.ok) throw new Error("Could not load the retry simulator.");
  const { instance } = await WebAssembly.instantiate(await response.arrayBuffer(), go.importObject);
  void go.run(instance);
}

export async function compare(timeline: Timeline, seq: number, seed: number): Promise<ForkView> {
  ready ??= boot().catch(error => { ready = undefined; throw error; });
  await ready;
  const json = window.compareRetry(JSON.stringify(timeline.events), seq, seed);
  if (!json) throw new Error("Select an event with a step.");
  return { ...JSON.parse(json), job_id: timeline.job.id, fork_id: "browser-" + seq + "-" + seed };
}
