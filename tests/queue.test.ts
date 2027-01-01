import assert from 'node:assert/strict';
import test from 'node:test';
import { computeBackoffMs } from '../src/backoff.ts';
import { JobQueue } from '../src/queue.ts';

test('computeBackoffMs produces deterministic bounded equal jitter and caps at maxMs', () => {
  assert.equal(computeBackoffMs(1, 1000, 10_000, () => 0), 500);
  assert.equal(computeBackoffMs(1, 1000, 10_000, () => 0.5), 750);
  assert.equal(computeBackoffMs(1, 1000, 10_000, () => 1), 1000);

  assert.equal(computeBackoffMs(2, 1000, 10_000, () => 0), 1000);
  assert.equal(computeBackoffMs(2, 1000, 10_000, () => 1), 2000);

  // Capped at maxMs and safe for large attempts (no Infinity/NaN).
  assert.equal(computeBackoffMs(5, 1000, 10_000, () => 0), 5000);
  assert.equal(computeBackoffMs(5, 1000, 10_000, () => 1), 10_000);
  assert.equal(computeBackoffMs(1000, 1000, 10_000, () => 1), 10_000);
  assert.equal(computeBackoffMs(1000, 0, 10_000, () => 0.5), 0);

  // Clamps jitter outside [0, 1].
  assert.equal(computeBackoffMs(1, 1000, 10_000, () => -2), 500);
  assert.equal(computeBackoffMs(1, 1000, 10_000, () => 3), 1000);

  // Rejects invalid arguments.
  assert.throws(() => computeBackoffMs(0, 1000, 10_000, () => 0.5), RangeError);
  assert.throws(() => computeBackoffMs(1, -1, 10_000, () => 0.5), RangeError);
  assert.throws(() => computeBackoffMs(1, 2000, 1000, () => 0.5), RangeError);
  assert.throws(() => computeBackoffMs(1, 1000, 10_000, () => Number.NaN), RangeError);
});

test('enqueue deduplicates by idempotencyKey without double-scheduling', () => {
  const queue = new JobQueue();
  const first = queue.enqueue({
    type: 'billing.charge',
    payload: { orderId: 'ord-1' },
    idempotencyKey: 'charge-ord-1',
    runAtMs: 1000,
  });
  const duplicate = queue.enqueue({
    type: 'billing.charge',
    payload: { orderId: 'ord-1' },
    idempotencyKey: 'charge-ord-1',
    runAtMs: 500,
  });

  assert.equal(first.deduplicated, false);
  assert.equal(duplicate.deduplicated, true);
  assert.equal(duplicate.jobId, first.jobId);
  assert.equal(queue.stats().total, 1);

  const job = queue.getJob(first.jobId)!;
  assert.equal(job.runAtMs, 1000);
  assert.deepEqual(job.payload, { orderId: 'ord-1' });

  // Dedup persists after completion.
  const claimed = queue.claim('w1', 1000, 500)!;
  queue.complete(claimed.id, 'w1');
  const afterComplete = queue.enqueue({
    type: 'billing.charge',
    payload: { orderId: 'ord-1' },
    idempotencyKey: 'charge-ord-1',
    runAtMs: 2000,
  });
  assert.equal(afterComplete.deduplicated, true);
  assert.equal(afterComplete.jobId, first.jobId);
  assert.equal(afterComplete.status, 'completed');
});

test('enqueue rejects conflicting type or payload for an existing idempotencyKey', () => {
  const queue = new JobQueue();
  const first = queue.enqueue({
    type: 'billing.charge',
    payload: { orderId: 'ord-1', amount: 100 },
    idempotencyKey: 'charge-ord-1',
  });

  // Same key, type, and deep-equal payload (different key order) deduplicates cleanly.
  const reordered = queue.enqueue({
    type: 'billing.charge',
    payload: { amount: 100, orderId: 'ord-1' },
    idempotencyKey: 'charge-ord-1',
  });
  assert.equal(reordered.deduplicated, true);
  assert.equal(reordered.jobId, first.jobId);

  assert.throws(
    () =>
      queue.enqueue({
        type: 'email.send',
        payload: { orderId: 'ord-1', amount: 100 },
        idempotencyKey: 'charge-ord-1',
      }),
    /idempotency key.*different/i,
  );
  assert.throws(
    () =>
      queue.enqueue({
        type: 'billing.charge',
        payload: { orderId: 'ord-1', amount: 999 },
        idempotencyKey: 'charge-ord-1',
      }),
    /idempotency key.*different/i,
  );
  assert.equal(queue.stats().total, 1);
});

test('delayed scheduling holds jobs until runAtMs and orders FIFO on ties', () => {
  const queue = new JobQueue();
  const later = queue.enqueue({ type: 't', payload: 'later', runAtMs: 5000 });
  const first = queue.enqueue({ type: 't', payload: 'first', runAtMs: 2000 });
  const second = queue.enqueue({ type: 't', payload: 'second', runAtMs: 2000 });

  assert.equal(queue.claim('w1', 1999, 1000), undefined);
  const c1 = queue.claim('w1', 2000, 1000)!;
  const c2 = queue.claim('w1', 2000, 1000)!;
  assert.equal(c1.id, first.jobId);
  assert.equal(c2.id, second.jobId);
  queue.complete(c1.id, 'w1');
  queue.complete(c2.id, 'w1');
  assert.equal(queue.claim('w1', 4999, 1000), undefined);
  assert.equal(queue.claim('w1', 5000, 1000)?.id, later.jobId);
});

test('claim skips active leases, reclaims expired leases, and rejects stale workers', () => {
  const queue = new JobQueue({ defaultMaxAttempts: 3 });
  const { jobId } = queue.enqueue({ type: 'sync', payload: {}, runAtMs: 100 });

  const c1 = queue.claim('worker-1', 100, 1000)!;
  assert.equal(c1.attempts, 1);
  assert.equal(queue.claim('worker-2', 500, 1000), undefined);
  assert.equal(queue.claim('worker-2', 1099, 1000), undefined);

  // Lease expires at 1100; worker-2 reclaims cleanly.
  const c2 = queue.claim('worker-2', 1100, 1000)!;
  assert.equal(c2.id, jobId);
  assert.equal(c2.attempts, 2);
  assert.equal(c2.lease?.workerId, 'worker-2');

  // Stale worker-1 cannot complete or fail the reclaimed job.
  assert.throws(() => queue.complete(jobId, 'worker-1'), /does not own lease/);
  assert.throws(() => queue.fail(jobId, 'worker-1', new Error('late'), 1200), /does not own lease/);

  // Explicit nowMs check also rejects expired owner even before another worker reclaims.
  assert.throws(() => queue.complete(jobId, 'worker-2', 2100), /expired/);

  const done = queue.complete(jobId, 'worker-2', 1500);
  assert.equal(done.status, 'completed');
  assert.throws(() => queue.complete(jobId, 'worker-2'), /not running/);
});

test('expired lease at maxAttempts transitions directly to dead_letter', () => {
  const queue = new JobQueue();
  const { jobId } = queue.enqueue({ type: 'poison', payload: {}, maxAttempts: 1, runAtMs: 0 });

  const c1 = queue.claim('worker-1', 0, 500)!;
  assert.equal(c1.attempts, 1);

  assert.equal(queue.claim('worker-2', 500, 500), undefined);
  const dlq = queue.listDlq();
  assert.equal(dlq.length, 1);
  assert.equal(dlq[0].id, jobId);
  assert.match(dlq[0].lastError ?? '', /Lease expired/);
});

test('retries use deterministic backoff, exhaust to DLQ, and requeueDlq recovers safely', () => {
  const queue = new JobQueue({
    baseBackoffMs: 1000,
    maxBackoffMs: 8000,
    defaultMaxAttempts: 3,
    jitterFn: () => 0.5,
  });

  const { jobId } = queue.enqueue({ type: 'webhook', payload: { url: '/hook' }, runAtMs: 0 });

  // Attempt 1 fails -> backoff = round(500 + 250) = 750ms
  const a1 = queue.claim('w1', 0, 1000)!;
  const r1 = queue.fail(a1.id, 'w1', new Error('500 #1'), 100);
  assert.equal(r1.status, 'queued');
  assert.equal(r1.backoffMs, 750);
  assert.equal(queue.claim('w1', 849, 1000), undefined);

  // Attempt 2 fails -> backoff = round(1000 + 500) = 1500ms
  const a2 = queue.claim('w1', 850, 1000)!;
  assert.equal(a2.attempts, 2);
  const r2 = queue.fail(a2.id, 'w1', new Error('500 #2'), 900);
  assert.equal(r2.status, 'queued');
  assert.equal(r2.backoffMs, 1500);
  assert.equal(queue.claim('w1', 2399, 1000), undefined);

  // Attempt 3 fails -> dead_letter
  const a3 = queue.claim('w1', 2400, 1000)!;
  assert.equal(a3.attempts, 3);
  const r3 = queue.fail(a3.id, 'w1', 'final timeout', 2500);
  assert.equal(r3.status, 'dead_letter');
  assert.equal(r3.backoffMs, undefined);

  assert.deepEqual(queue.stats(), {
    total: 1,
    queued: 0,
    running: 0,
    completed: 0,
    deadLetter: 1,
  });

  const dlq = queue.listDlq();
  assert.equal(dlq.length, 1);
  assert.equal(dlq[0].id, jobId);
  assert.equal(dlq[0].lastError, 'final timeout');
  assert.equal(dlq[0].deadLetteredAtMs, 2500);

  // Operator requeues; attempts reset and job completes cleanly.
  const requeued = queue.requeueDlq(jobId, 5000);
  assert.equal(requeued.status, 'queued');
  assert.equal(requeued.attempts, 0);
  assert.equal(requeued.runAtMs, 5000);
  assert.equal(requeued.deadLetteredAtMs, undefined);
  assert.equal(requeued.lastError, undefined);
  assert.equal(queue.listDlq().length, 0);

  const recovered = queue.claim('w2', 5000, 1000)!;
  assert.equal(recovered.attempts, 1);
  queue.complete(recovered.id, 'w2', 5100);

  // Non-DLQ jobs cannot be requeued.
  assert.throws(() => queue.requeueDlq(jobId, 6000), /not in dead_letter/);
  assert.deepEqual(queue.stats(), {
    total: 1,
    queued: 0,
    running: 0,
    completed: 1,
    deadLetter: 0,
  });
});

test('returned job snapshots cannot mutate internal queue state', () => {
  const queue = new JobQueue();
  const { jobId } = queue.enqueue({ type: 'copy', payload: {}, runAtMs: 0 });
  const claimed = queue.claim('w1', 0, 1000)!;
  claimed.status = 'completed';
  claimed.lease!.workerId = 'attacker';

  const current = queue.getJob(jobId)!;
  assert.equal(current.status, 'running');
  assert.equal(current.lease?.workerId, 'w1');
});

test('validates enqueue, claim, and unknown job errors', () => {
  const queue = new JobQueue();
  assert.throws(() => queue.enqueue({ type: ' ', payload: {} }), RangeError);
  assert.throws(() => queue.enqueue({ type: 'a', payload: {}, idempotencyKey: '' }), RangeError);
  assert.throws(() => queue.enqueue({ type: 'a', payload: {}, maxAttempts: 0 }), RangeError);
  assert.throws(() => queue.enqueue({ type: 'a', payload: {}, runAtMs: Number.NaN }), RangeError);
  assert.throws(() => queue.claim('', 0, 1000), RangeError);
  assert.throws(() => queue.claim('w1', 0, 0), RangeError);
  assert.throws(() => queue.complete('missing', 'w1'), /not found/);
  assert.throws(() => queue.requeueDlq('missing', 0), /not found/);
});
