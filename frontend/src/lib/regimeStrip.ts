/**
 * The record-only regime strip: how likely it is that SPY's daily returns just changed regime, and whether the risk estimates
 * are keeping their usual memory. Both come from the nightly gauge (`/predictions/equity-regime`). Nothing sizes or trades by
 * either, and the strip says so. Design: reports/Regime strip and microstructure chip design - 21 Nov.md.
 */

export interface RegimeReading {
  as_of?: string | null;
  /** 0 to 1: the chance SPY's regime changed within its last 3 daily returns. Null when it cannot be measured. */
  changepoint_p3?: number | null;
  /** 1 (normal memory) or 0.5 (older data forgotten twice as fast). 1 when the probability is null, so it means nothing alone. */
  cov_halflife_mult?: number | null;
}

export interface RegimeStripView {
  /** Whole percent as words: "3%", or "under 1%". */
  chance: string;
  /** What the models are doing with older data, or null when the backend sent a value this screen does not know. */
  memory: string | null;
  /** The last trading session the run used, `YYYY-MM-DD`. */
  asOf: string;
  stale: boolean;
}

/** The same limit the trader uses on its own scores: more than 2 weekdays behind is stale. */
export const MAX_WEEKDAYS_BEHIND = 2;

const DAY_MS = 86_400_000;

/** The calendar day in New York, where the sessions are, as `YYYY-MM-DD`. */
export function newYorkDay(now: Date): string {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit' }).format(now);
}

/** Weekdays after `from`, up to and including `to`. Holidays are not tracked. */
export function weekdaysBetween(from: string, to: string): number {
  const start = Date.parse(`${from}T00:00:00Z`);
  const end = Date.parse(`${to}T00:00:00Z`);
  if (!Number.isFinite(start) || !Number.isFinite(end)) return 0;
  let n = 0;
  for (let t = start + DAY_MS; t <= end; t += DAY_MS) {
    const d = new Date(t).getUTCDay();
    if (d !== 0 && d !== 6) n += 1;
  }
  return n;
}

/** Null (no strip at all) without a usable probability and date: a missing reading must never look calm. */
export function regimeStripView(reading: RegimeReading | null | undefined, now: Date): RegimeStripView | null {
  const p = reading?.changepoint_p3;
  const asOf = reading?.as_of?.slice(0, 10);
  if (typeof p !== 'number' || !Number.isFinite(p) || p < 0 || p > 1) return null;
  if (!asOf || !/^\d{4}-\d{2}-\d{2}$/.test(asOf)) return null;
  const pct = Math.round(p * 100);
  const mult = reading?.cov_halflife_mult;
  return {
    chance: pct < 1 ? 'under 1%' : `${pct}%`,
    memory:
      mult === 1
        ? 'risk estimates keep their normal memory'
        : mult === 0.5
          ? 'risk estimates are forgetting older data twice as fast'
          : null,
    asOf,
    stale: weekdaysBetween(asOf, newYorkDay(now)) > MAX_WEEKDAYS_BEHIND,
  };
}
