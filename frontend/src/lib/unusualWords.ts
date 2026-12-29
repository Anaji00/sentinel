/**
 * Unambiguous plain-English intensity labels for the two distinct scales that
 * previously collided under the same `unusualWords()` function name:
 *   1. `anomalyLevelWords(score)` — bounded 0..1 event anomaly score.
 *   2. `zScoreLevelWords(z)` — signed z-score against a baseline distribution.
 */

export type AnomalyBand = 'Very unusual' | 'Unusual' | 'Routine';

/** Band a 0..1 anomaly score into plain English. */
export function anomalyLevelWords(score: number): AnomalyBand {
  if (!Number.isFinite(score)) return 'Routine';
  if (score >= 0.9) return 'Very unusual';
  if (score >= 0.7) return 'Unusual';
  return 'Routine';
}

/** Describe a signed z-score against its historical baseline. */
export function zScoreLevelWords(z: number | null | undefined): string {
  if (z == null || !Number.isFinite(z)) return 'not enough history to compare';
  const a = Math.abs(z);
  const dir = z >= 0 ? 'above' : 'below';
  if (a >= 4) return `far ${dir} its usual level`;
  if (a >= 2) return `well ${dir} its usual level`;
  return 'near its usual level';
}
