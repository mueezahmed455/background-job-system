# background-job-system

[![CI](https://github.com/mueezahmed455/background-job-system/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/background-job-system/actions/workflows/ci.yml)

Minimal, zero-dependency background job scheduler and dead-letter queue (DLQ) engine running on Node.js v24 native TypeScript (erasable syntax only).

## Features

- **Idempotent enqueueing**: unique `idempotencyKey` deduplication returns the existing `jobId` with `deduplicated: true` without double-scheduling.
- **State machine**: `queued -> running (leased) -> completed | queued (backoff retry) | dead_letter`.
- **Worker leases**: `claim(workerId, nowMs, leaseMs)` skips active leases, reclaims expired leases, and moves jobs that exhaust `maxAttempts` on lease expiry directly to `dead_letter`.
- **Lease ownership checks**: `complete()` and `fail()` reject stale or non-owning workers.
- **Deterministic backoff**: `computeBackoffMs(attempt, baseMs, maxMs, jitterFn)` implements exponential backoff with bounded equal jitter (`[exp / 2, exp]`, capped at `maxMs`) and accepts an injectable `jitterFn` for deterministic tests.
- **DLQ recovery**: `listDlq()` inspects dead-lettered jobs; `requeueDlq(jobId, nowMs)` safely resets attempts and reschedules for retry.

## Run

```bash
npm test
npm run demo
```

## Scope

This is an **in-memory** scheduler and DLQ engine for single-process testing and architecture validation. Redis/BullMQ and PostgreSQL persistence adapters are future backends; jobs are not durable across process restarts and there is no multi-process coordination yet.
