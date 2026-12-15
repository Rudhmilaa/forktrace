import { pages, replayBase } from "./replay";
import type { DemoStart, ForkView, Timeline } from "./types";

async function errorText(res: Response): Promise<string> {
  const text = (await res.text()).trim();
  if (!text) return `${res.status} ${res.statusText}`.trim();
  try {
    const body = JSON.parse(text) as { error?: unknown; message?: unknown };
    if (typeof body.error === "string" && body.error) return body.error;
    if (typeof body.message === "string" && body.message) return body.message;
  } catch {
    return text;
  }
  return text;
}

async function postJSON<T>(url: string, body?: unknown): Promise<T> {
  const res = await fetch(url, {
    method: "POST",
    headers: body === undefined ? undefined : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await errorText(res));
  return (await res.json()) as T;
}

export function artifactURL(jobId: string, step: string): string {
  if (pages) return replayBase + step + (step === "manifest" ? ".json" : ".png");
  return `/api/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(step)}`;
}

export function startDemo(): Promise<DemoStart> {
  return postJSON<DemoStart>("/api/demo/start");
}

export async function restartDemo(jobId: string): Promise<void> {
  const res = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/restart`, { method: "POST" });
  if (!res.ok) throw new Error(await errorText(res));
}

export async function getTimeline(jobId: string): Promise<Timeline> {
  const res = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/timeline`);
  if (!res.ok) throw new Error(await errorText(res));
  return (await res.json()) as Timeline;
}

export function createFork(jobId: string, afterSeq: number, seed: number): Promise<ForkView> {
  return postJSON<ForkView>(`/api/jobs/${encodeURIComponent(jobId)}/forks`, {
    after_seq: afterSeq,
    seed,
  });
}
