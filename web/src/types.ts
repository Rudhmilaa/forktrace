export interface Job {
  id: string;
  status: string;
  workflow: string;
  input_key: string;
  crash_after?: string;
  created_at: string;
  updated_at: string;
}

export interface Step {
  name: string;
  status: string;
  attempt_number: number;
  attempt_id?: string;
  worker_id?: string;
  fencing_token: number;
  lease_expires_at?: string;
  artifact_key?: string;
  result_hash?: string;
  adopted: boolean;
  verified: boolean;
}

export interface Event {
  seq: number;
  job_id?: string;
  type: string;
  step?: string;
  attempt_id?: string;
  attempt_number?: number;
  worker_id?: string;
  fencing_token?: number;
  lease_expires_at?: string;
  artifact_key?: string;
  result_hash?: string;
  source: string;
  payload?: unknown;
  created_at: string;
  simulated?: boolean;
}

export interface OutstandingLease {
  step: string;
  attempt_number: number;
  attempt_id: string;
  worker_id: string;
  fencing_token: number;
  lease_expires_at: string;
  expired: boolean;
  artifact_key: string;
  artifact_present: boolean;
  observed_hash?: string;
  acknowledged: boolean;
  evidence: string;
}

export interface Timeline {
  job: Job;
  steps: Step[];
  events: Event[];
  live: {
    outstanding_lease: OutstandingLease | null;
  };
}

export interface DemoStart {
  job_id: string;
  worker_id: string;
  status: string;
}

export interface ScheduledAttempt {
  number: number;
  start_ms: number;
  outcome: string;
  backoff_ms: number;
}

export interface SimEvent {
  seq: number;
  type: string;
  step: string;
  attempt_number: number;
  start_ms: number;
  backoff_ms: number;
  source: string;
  simulated: boolean;
}

export interface SimRun {
  policy: string;
  elapsed_ms: number;
  attempts: number;
  succeeded: boolean;
  schedule: ScheduledAttempt[];
  events: SimEvent[];
}

export interface ForkView {
  fork_id: string;
  job_id: string;
  simulated: boolean;
  after_seq: number;
  seed: number;
  step: string;
  prefix: Event[];
  fixed: SimRun;
  exponential: SimRun;
}
