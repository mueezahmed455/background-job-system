import { JobQueue } from './queue.ts';

const queue = new JobQueue({
  baseBackoffMs: 1000,
  maxBackoffMs: 10_000,
  defaultMaxAttempts: 2,
  jitterFn: () => 0.5,
});

const t0 = 1_700_000_000_000;

const first = queue.enqueue({
  type: 'email.send',
  payload: { to: 'ops@example.com' },
  idempotencyKey: 'welcome-42',
  runAtMs: t0,
});
const dup = queue.enqueue({
  type: 'email.send',
  payload: { to: 'ops@example.com' },
  idempotencyKey: 'welcome-42',
  runAtMs: t0 + 5000,
});
console.log('enqueue:', first, '| duplicate:', dup);

const delayed = queue.enqueue({
  type: 'invoice.sync',
  payload: { invoiceId: 'inv-99' },
  runAtMs: t0 + 2000,
  maxAttempts: 2,
});
console.log('delayed enqueued:', delayed.jobId);

// Claim #1: worker-a gets the due email job; worker-b sees nothing yet.
const j1 = queue.claim('worker-a', t0, 1000)!;
const skipped = queue.claim('worker-b', t0 + 100, 1000);
console.log('claimed:', j1.type, 'by', j1.lease?.workerId, '| active lease skipped:', skipped === undefined);

// Lease expires before worker-a finishes; worker-b reclaims and completes.
const j1Reclaimed = queue.claim('worker-b', t0 + 1000, 1000)!;
try {
  queue.complete(j1.id, 'worker-a');
} catch (err) {
  console.log('stale worker rejected:', (err as Error).message);
}
queue.complete(j1Reclaimed.id, 'worker-b');
console.log('completed after reclaim:', j1Reclaimed.id, 'attempts=', j1Reclaimed.attempts);

// Delayed job fails with deterministic backoff, then exhausts retries into DLQ.
const d1 = queue.claim('worker-a', t0 + 2000, 1000)!;
const f1 = queue.fail(d1.id, 'worker-a', new Error('upstream 503'), t0 + 2100);
console.log('retry scheduled: status=', f1.status, 'backoffMs=', f1.backoffMs);

const d2 = queue.claim('worker-a', t0 + 2100 + f1.backoffMs!, 1000)!;
const f2 = queue.fail(d2.id, 'worker-a', new Error('upstream timeout'), t0 + 2200 + f1.backoffMs!);
console.log('exhausted: status=', f2.status, 'dlqCount=', queue.listDlq().length);

// Operator inspects DLQ, requeues, and worker completes cleanly.
const [dead] = queue.listDlq();
queue.requeueDlq(dead.id, t0 + 10_000);
const recovered = queue.claim('worker-c', t0 + 10_000, 1000)!;
queue.complete(recovered.id, 'worker-c');

console.log('dlq after recovery:', queue.listDlq().length);
console.log('stats:', queue.stats());
