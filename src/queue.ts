import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { computeBackoffMs } from './backoff.ts';
import type { JitterFn } from './backoff.ts';

export type JobStatus = 'queued' | 'running' | 'completed' | 'dead_letter';

export interface JobLease {
  workerId: string;
  leasedAtMs: number;
  expiresAtMs: number;
}

export interface Job<T = unknown> {
  id: string;
  type: string;
  payload: T;
  status: JobStatus;
  idempotencyKey?: string;
  attempts: number;
  maxAttempts: number;
  runAtMs: number;
  createdAtMs: number;
  updatedAtMs: number;
  completedAtMs?: number;
  deadLetteredAtMs?: number;
  lastError?: string;
  lease?: JobLease;
}

export interface EnqueueInput<T = unknown> {
  type: string;
  payload: T;
  idempotencyKey?: string;
  maxAttempts?: number;
  runAtMs?: number;
}

export interface EnqueueResult {
  jobId: string;
  deduplicated: boolean;
  status: JobStatus;
}

export interface FailResult<T = unknown> {
  status: 'queued' | 'dead_letter';
  job: Job<T>;
  backoffMs?: number;
}

export interface QueueStats {
  total: number;
  queued: number;
  running: number;
  completed: number;
  deadLetter: number;
}

export interface JobQueueOptions {
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  defaultMaxAttempts?: number;
  jitterFn?: JitterFn;
}

function cloneJob<T>(job: Job<T>): Job<T> {
  return {
    ...job,
    lease: job.lease ? { ...job.lease } : undefined,
  };
}

function assertNonEmptyString(value: string, label: string): void {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new RangeError(`${label} must be a non-empty string`);
  }
}

function assertFiniteMs(value: number, label: string): void {
  if (!Number.isFinite(value)) {
    throw new RangeError(`${label} must be a finite number, got ${value}`);
  }
}

export class JobQueue {
  readonly #jobs = new Map<string, Job>();
  readonly #idempotencyIndex = new Map<string, string>();
  readonly #baseBackoffMs: number;
  readonly #maxBackoffMs: number;
  readonly #defaultMaxAttempts: number;
  readonly #jitterFn: JitterFn;

  constructor(options: JobQueueOptions = {}) {
    this.#baseBackoffMs = options.baseBackoffMs ?? 1000;
    this.#maxBackoffMs = options.maxBackoffMs ?? 30_000;
    this.#defaultMaxAttempts = options.defaultMaxAttempts ?? 3;
    this.#jitterFn = options.jitterFn ?? Math.random;

    if (!Number.isInteger(this.#defaultMaxAttempts) || this.#defaultMaxAttempts < 1) {
      throw new RangeError('defaultMaxAttempts must be an integer >= 1');
    }
    computeBackoffMs(1, this.#baseBackoffMs, this.#maxBackoffMs, this.#jitterFn);
  }

  enqueue<T = unknown>(input: EnqueueInput<T>): EnqueueResult {
    assertNonEmptyString(input.type, 'type');
    if (input.idempotencyKey !== undefined) {
      assertNonEmptyString(input.idempotencyKey, 'idempotencyKey');
      const existingId = this.#idempotencyIndex.get(input.idempotencyKey);
      if (existingId !== undefined) {
        const existing = this.#jobs.get(existingId)!;
        if (
          existing.type !== input.type ||
          !isDeepStrictEqual(existing.payload, input.payload)
        ) {
          throw new Error(
            `Idempotency key "${input.idempotencyKey}" already used with a different type or payload`,
          );
        }
        return { jobId: existing.id, deduplicated: true, status: existing.status };
      }
    }

    const maxAttempts = input.maxAttempts ?? this.#defaultMaxAttempts;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new RangeError(`maxAttempts must be an integer >= 1, got ${maxAttempts}`);
    }

    const nowMs = Date.now();
    const runAtMs = input.runAtMs ?? nowMs;
    assertFiniteMs(runAtMs, 'runAtMs');

    const id = randomUUID();
    const job: Job<T> = {
      id,
      type: input.type,
      payload: input.payload,
      status: 'queued',
      idempotencyKey: input.idempotencyKey,
      attempts: 0,
      maxAttempts,
      runAtMs,
      createdAtMs: nowMs,
      updatedAtMs: runAtMs,
    };

    this.#jobs.set(id, job);
    if (input.idempotencyKey !== undefined) {
      this.#idempotencyIndex.set(input.idempotencyKey, id);
    }

    return { jobId: id, deduplicated: false, status: 'queued' };
  }

  claim<T = unknown>(workerId: string, nowMs: number, leaseMs: number): Job<T> | undefined {
    assertNonEmptyString(workerId, 'workerId');
    assertFiniteMs(nowMs, 'nowMs');
    if (!Number.isFinite(leaseMs) || leaseMs <= 0) {
      throw new RangeError(`leaseMs must be a finite number > 0, got ${leaseMs}`);
    }

    this.#reclaimExpiredLeases(nowMs);

    let candidate: Job | undefined;
    for (const job of this.#jobs.values()) {
      if (job.status !== 'queued' || job.runAtMs > nowMs) continue;
      if (!candidate || job.runAtMs < candidate.runAtMs) {
        candidate = job;
      }
    }

    if (!candidate) return undefined;

    candidate.status = 'running';
    candidate.attempts += 1;
    candidate.updatedAtMs = nowMs;
    candidate.lease = {
      workerId,
      leasedAtMs: nowMs,
      expiresAtMs: nowMs + leaseMs,
    };

    return cloneJob(candidate as Job<T>);
  }

  complete<T = unknown>(jobId: string, workerId: string, nowMs?: number): Job<T> {
    const job = this.#requireOwnedRunningJob(jobId, workerId, nowMs);
    const ts = nowMs ?? job.updatedAtMs;
    job.status = 'completed';
    job.lease = undefined;
    job.completedAtMs = ts;
    job.updatedAtMs = ts;
    return cloneJob(job as Job<T>);
  }

  fail<T = unknown>(jobId: string, workerId: string, error: unknown, nowMs: number): FailResult<T> {
    assertFiniteMs(nowMs, 'nowMs');
    const job = this.#requireOwnedRunningJob(jobId, workerId, nowMs);

    job.lastError = error instanceof Error ? error.message : String(error);
    job.lease = undefined;
    job.updatedAtMs = nowMs;

    if (job.attempts >= job.maxAttempts) {
      job.status = 'dead_letter';
      job.deadLetteredAtMs = nowMs;
      return { status: 'dead_letter', job: cloneJob(job as Job<T>) };
    }

    const backoffMs = computeBackoffMs(
      job.attempts,
      this.#baseBackoffMs,
      this.#maxBackoffMs,
      this.#jitterFn,
    );
    job.status = 'queued';
    job.runAtMs = nowMs + backoffMs;
    return { status: 'queued', job: cloneJob(job as Job<T>), backoffMs };
  }

  getJob<T = unknown>(jobId: string): Job<T> | undefined {
    const job = this.#jobs.get(jobId);
    return job ? cloneJob(job as Job<T>) : undefined;
  }

  listDlq(): Job[] {
    const dlq: Job[] = [];
    for (const job of this.#jobs.values()) {
      if (job.status === 'dead_letter') dlq.push(cloneJob(job));
    }
    return dlq;
  }

  requeueDlq<T = unknown>(jobId: string, nowMs: number): Job<T> {
    assertFiniteMs(nowMs, 'nowMs');
    const job = this.#jobs.get(jobId);
    if (!job) throw new Error(`Job not found: ${jobId}`);
    if (job.status !== 'dead_letter') {
      throw new Error(`Job ${jobId} is not in dead_letter status (current: ${job.status})`);
    }

    job.status = 'queued';
    job.attempts = 0;
    job.runAtMs = nowMs;
    job.updatedAtMs = nowMs;
    job.deadLetteredAtMs = undefined;
    job.lastError = undefined;
    job.lease = undefined;

    return cloneJob(job as Job<T>);
  }

  stats(): QueueStats {
    const counts: QueueStats = { total: 0, queued: 0, running: 0, completed: 0, deadLetter: 0 };
    for (const job of this.#jobs.values()) {
      counts.total += 1;
      if (job.status === 'queued') counts.queued += 1;
      else if (job.status === 'running') counts.running += 1;
      else if (job.status === 'completed') counts.completed += 1;
      else counts.deadLetter += 1;
    }
    return counts;
  }

  #reclaimExpiredLeases(nowMs: number): void {
    for (const job of this.#jobs.values()) {
      if (job.status !== 'running' || !job.lease || job.lease.expiresAtMs > nowMs) continue;
      job.lease = undefined;
      job.updatedAtMs = nowMs;
      if (job.attempts >= job.maxAttempts) {
        job.status = 'dead_letter';
        job.deadLetteredAtMs = nowMs;
        job.lastError = 'Lease expired after reaching maxAttempts';
      } else {
        job.status = 'queued';
        job.runAtMs = nowMs;
        job.lastError = 'Lease expired';
      }
    }
  }

  #requireOwnedRunningJob(jobId: string, workerId: string, nowMs?: number): Job {
    assertNonEmptyString(workerId, 'workerId');
    const job = this.#jobs.get(jobId);
    if (!job) throw new Error(`Job not found: ${jobId}`);
    if (job.status !== 'running' || !job.lease) {
      throw new Error(`Job ${jobId} is not running (current: ${job.status})`);
    }
    if (job.lease.workerId !== workerId) {
      throw new Error(
        `Worker ${workerId} does not own lease for job ${jobId} (owner: ${job.lease.workerId})`,
      );
    }
    if (nowMs !== undefined && job.lease.expiresAtMs <= nowMs) {
      throw new Error(`Lease for job ${jobId} expired at ${job.lease.expiresAtMs}`);
    }
    return job;
  }
}
