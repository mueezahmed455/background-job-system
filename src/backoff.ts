export type JitterFn = () => number;

/**
 * Deterministic exponential backoff with equal jitter bounded to [exp/2, exp]
 * (capped at maxMs), where exp = min(maxMs, baseMs * 2^(attempt - 1)).
 */
export function computeBackoffMs(
  attempt: number,
  baseMs = 1000,
  maxMs = 30_000,
  jitterFn: JitterFn = Math.random,
): number {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new RangeError(`attempt must be an integer >= 1, got ${attempt}`);
  }
  if (!Number.isFinite(baseMs) || baseMs < 0) {
    throw new RangeError(`baseMs must be a finite number >= 0, got ${baseMs}`);
  }
  if (!Number.isFinite(maxMs) || maxMs < baseMs) {
    throw new RangeError(`maxMs must be a finite number >= baseMs, got ${maxMs}`);
  }

  const rawJitter = jitterFn();
  if (!Number.isFinite(rawJitter)) {
    throw new RangeError(`jitterFn must return a finite number, got ${rawJitter}`);
  }
  const jitter = Math.min(1, Math.max(0, rawJitter));

  if (baseMs === 0) return 0;

  const exp = Math.min(maxMs, baseMs * 2 ** (attempt - 1));
  const half = exp / 2;
  return Math.round(half + half * jitter);
}
