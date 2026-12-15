export function evidenceLabel(source: string): string {
  switch (source) {
    case "api":
      return "api commit";
    case "worker":
      return "worker commit";
    case "controller":
      return "controller observation";
    case "simulator":
      return "simulated";
    default:
      return source;
  }
}

export function elapsedSeconds(ms: number): string {
  const seconds = ms / 1000;
  if (Number.isInteger(seconds)) return `${seconds} s`;
  const text = seconds.toFixed(3).replace(/0+$/, "").replace(/\.$/, "");
  return `${text} s`;
}

export function formatValue(value: unknown): string {
  if (value == null || value === "") return "—";
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return JSON.stringify(value);
}

export function isAdopted(payload: unknown): boolean {
  return (
    !!payload &&
    typeof payload === "object" &&
    "adopted" in payload &&
    (payload as { adopted: unknown }).adopted === true
  );
}

const FIELD_ORDER = [
  "seq",
  "type",
  "step",
  "attempt_number",
  "attempt_id",
  "worker_id",
  "fencing_token",
  "lease_expires_at",
  "artifact_key",
  "result_hash",
  "source",
  "job_id",
  "created_at",
  "simulated",
];

const MONO_FIELDS = new Set([
  "seq",
  "attempt_id",
  "worker_id",
  "fencing_token",
  "lease_expires_at",
  "artifact_key",
  "result_hash",
  "job_id",
]);

export function isMonoField(key: string): boolean {
  return MONO_FIELDS.has(key);
}

export function eventFields(event: object): [string, unknown][] {
  const record = event as Record<string, unknown>;
  const remaining = new Set(Object.keys(record));
  const rows: [string, unknown][] = [];
  for (const key of FIELD_ORDER) {
    if (!remaining.has(key)) continue;
    rows.push([key, record[key]]);
    remaining.delete(key);
  }
  for (const key of remaining) {
    if (key === "payload") continue;
    rows.push([key, record[key]]);
  }
  return rows;
}
