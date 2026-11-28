/** Where in the last day nothing at all was stored, laid out on a bar. */

export interface Gap {
  from: string;
  to: string;
  minutes: number;
}

export interface GapReport {
  from: string;
  to: string;
  min_minutes: number;
  gaps: Gap[];
}

/** `1 h 20 min`, `45 min`. */
export function spanLength(minutes: number): string {
  const h = Math.floor(minutes / 60);
  const m = Math.round(minutes % 60);
  if (h === 0) return `${m} min`;
  return m === 0 ? `${h} h` : `${h} h ${m} min`;
}

export function gapSentence(r: GapReport): string {
  if (r.gaps.length === 0) return `No stretch of ${r.min_minutes} minutes or more without stored data in the last 24 hours.`;
  const total = r.gaps.reduce((sum, g) => sum + g.minutes, 0);
  return `Nothing was stored for ${spanLength(total)} of the last 24 hours, in ${r.gaps.length} ${r.gaps.length === 1 ? 'stretch' : 'stretches'}. A quiet spot in that time is missing data, not a quiet market.`;
}

/** Each gap as a left offset and a width, in percent of the window. */
export function gapMarks(r: GapReport): { left: number; width: number; gap: Gap }[] {
  const start = Date.parse(r.from);
  const whole = Date.parse(r.to) - start;
  if (!(whole > 0)) return [];
  return r.gaps.map((gap) => {
    const left = Math.max(0, ((Date.parse(gap.from) - start) / whole) * 100);
    const right = Math.min(100, ((Date.parse(gap.to) - start) / whole) * 100);
    return { left, width: Math.max(0.4, right - left), gap };
  });
}
