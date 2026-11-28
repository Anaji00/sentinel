/** The maths behind a number that counts up when it first appears. The component that draws it lives in components/ui/CountUp.tsx. */

export const COUNT_UP_MS = 900;

/** Fast at the start, settling at the end: 0 maps to 0 and 1 maps to 1. */
export function easeOutCubic(t: number): number {
  const x = Math.min(1, Math.max(0, t));
  return 1 - Math.pow(1 - x, 3);
}

/** The value part of the way from `from` to `to` after `elapsedMs` of `durationMs`. Lands exactly on `to` at the end. */
export function countValue(from: number, to: number, elapsedMs: number, durationMs: number = COUNT_UP_MS): number {
  if (!Number.isFinite(from) || !Number.isFinite(to)) return to;
  if (durationMs <= 0 || elapsedMs >= durationMs) return to;
  return from + (to - from) * easeOutCubic(elapsedMs / durationMs);
}
