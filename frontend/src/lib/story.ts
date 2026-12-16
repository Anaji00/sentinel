/**
 * Shapes and pure helpers for the activity views: /stocks/{ticker}/story, /stocks/{ticker}/day, /stocks/pulse, /stocks/beats.
 * Counts come from the subject board's daily table; "usual" is its own expected level for that subject and kind.
 */

export interface Cell {
  day: string;
  events: number | null;
  expected: number | null;
  surprise: number | null;
}

export interface Lane {
  kind: string;
  cells: Cell[];
}

export interface Story {
  ticker: string;
  days: number;
  closes: { day: string; close: number }[];
  lanes: Lane[];
  earnings: { day: string; eps_actual: number | null; eps_estimate: number | null }[];
  unavailable: string[];
}

export interface DayRecords {
  ticker: string;
  day: string;
  records: { kind: string; at: string; headline: string | null; url: string | null }[];
}

export interface Pulse {
  days: number;
  kinds: Lane[];
  sectors: Lane[];
  unavailable: string[];
}

export interface Beats {
  beats: Record<string, { period: string; surprise_pct: number | null }[]>;
}

/** Everyday names for the kinds of data the collectors record. An unknown kind is shown with its underscores removed. */
export const KIND_WORD: Record<string, string> = {
  headline: 'News',
  social_signal: 'Social chatter',
  regulatory_event: 'Regulators',
  filing: 'Filings',
  insider_trade: 'Insider trades',
  insider_cluster: 'Insider clusters',
  earnings_surprise: 'Earnings surprises',
  earnings_reaction: 'Earnings reactions',
  options_flow: 'Big options bets',
  equity_block: 'Block trades',
  market_anomaly: 'Unusual price moves',
  crypto_trade: 'Crypto trades',
  crypto_liquidation: 'Crypto liquidations',
  crypto_perp_funding: 'Crypto funding',
  price: 'Price',
  vessel_sts: 'Ship-to-ship transfers',
  vessel_dark: 'Ships gone dark',
  vessel_spoof: 'Ship position spoofing',
  flight_anomaly: 'Unusual flights',
  prediction_market_trade: 'Prediction markets',
  supply_chain_metric: 'Supply chain',
};

export const kindWord = (kind: string): string => KIND_WORD[kind] ?? kind.replace(/_/g, ' ');

/**
 * How far a day ran above its usual, 0 (usual or below) to 3 (far above); null when it cannot be told.
 * The stored surprise (minus log10 of the chance of a count this high) is used first; without it, the count against the usual level.
 */
export function heat(c: Pick<Cell, 'events' | 'expected' | 'surprise'> | undefined): number | null {
  if (!c || c.events == null) return null;
  if (c.surprise != null && Number.isFinite(c.surprise)) {
    return c.surprise >= 3 ? 3 : c.surprise >= 2 ? 2 : c.surprise >= 1 ? 1 : 0;
  }
  if (c.expected == null || !Number.isFinite(c.expected)) return null;
  const ratio = (c.events + 0.5) / (c.expected + 0.5);
  return ratio >= 4 ? 3 : ratio >= 2 ? 2 : ratio >= 1.25 ? 1 : 0;
}

/** Background classes by heat. Null (no reading) is drawn as an outline only, never as a quiet day. */
export const HEAT_CLASS = [
  'bg-caution/15',
  'bg-caution/40',
  'bg-caution/70',
  'bg-negative',
] as const;
export const heatClass = (h: number | null): string =>
  h == null ? 'border border-line/60' : HEAT_CLASS[h];

/** Every calendar day from `days - 1` days before `today` up to `today`, as YYYY-MM-DD, oldest first. */
export function dayRange(days: number, today: Date): string[] {
  const out: string[] = [];
  const base = Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate());
  for (let i = days - 1; i >= 0; i--)
    out.push(new Date(base - i * 86_400_000).toISOString().slice(0, 10));
  return out;
}

/** A lane's cells by day, for lookups while drawing. */
export function byDay(lane: Lane): Map<string, Cell> {
  return new Map(lane.cells.map((c) => [c.day.slice(0, 10), c]));
}

/** Lanes busiest first by how many days ran above usual, so the loud ones are on top; ties keep their order. */
export function loudestFirst(lanes: Lane[]): Lane[] {
  const score = (l: Lane) => l.cells.reduce((s, c) => s + (heat(c) ?? 0), 0);
  return lanes
    .map((l, i) => ({ l, i, s: score(l) }))
    .sort((a, b) => b.s - a.s || a.i - b.i)
    .map((x) => x.l);
}

/** "40 filings, usually about 20" for one cell; says so when the usual level is unknown. */
export function cellWords(kind: string, c: Cell | undefined): string {
  if (!c || c.events == null) return `${kindWord(kind)}: nothing recorded`;
  const usual =
    c.expected == null
      ? 'usual level not known'
      : c.expected < 1
        ? 'usually under 1'
        : `usually about ${Math.round(c.expected)}`;
  return `${kindWord(kind)}: ${Math.round(c.events)}, ${usual}`;
}

/**
 * Points for a line through the values that exist, scaled to a box. A gap breaks the line unless `bridge` is set, for series
 * where a gap is a day without trading (weekends, holidays) rather than missing data.
 */
export function linePath(
  values: (number | null)[],
  w: number,
  h: number,
  pad = 2,
  bridge = false,
): string {
  const present = values.filter((v): v is number => v != null && Number.isFinite(v));
  if (present.length < 2) return '';
  const lo = Math.min(...present);
  const hi = Math.max(...present);
  const span = hi - lo || 1;
  const step = values.length > 1 ? w / (values.length - 1) : w;
  let d = '';
  let pen = false;
  values.forEach((v, i) => {
    if (v == null || !Number.isFinite(v)) {
      if (!bridge) pen = false;
      return;
    }
    const x = (i * step).toFixed(1);
    const y = (pad + (h - 2 * pad) * (1 - (v - lo) / span)).toFixed(1);
    d += `${pen ? 'L' : 'M'}${x},${y}`;
    pen = true;
  });
  return d;
}

/** Closes laid on the calendar: a day without a close (weekend, holiday, not stored) is null, not carried forward. */
export function closesOnDays(days: string[], closes: Story['closes']): (number | null)[] {
  const m = new Map(closes.map((c) => [c.day.slice(0, 10), c.close]));
  return days.map((d) => m.get(d) ?? null);
}

/** Beat (surprise above zero), miss (below) or unknown, for each of up to four quarters, newest first. */
export function beatMarks(
  rows: Beats['beats'][string] | undefined,
): ('beat' | 'miss' | 'flat' | 'unknown')[] {
  return (rows ?? [])
    .slice(0, 4)
    .map((r) =>
      r.surprise_pct == null
        ? 'unknown'
        : r.surprise_pct > 0
          ? 'beat'
          : r.surprise_pct < 0
            ? 'miss'
            : 'flat',
    );
}

/** The newest day any lane holds, as a Date at UTC midnight; null when nothing is stored. */
export function latestDay(p: Pick<Pulse, 'kinds'>): Date | null {
  let max = '';
  for (const l of p.kinds) for (const c of l.cells) if (c.day > max) max = c.day.slice(0, 10);
  return max ? new Date(`${max}T00:00:00Z`) : null;
}

/**
 * Kinds that carry a stock as their subject only from this day (subject tagging began 15-16 Dec 2026). Before it they are counted
 * across the market only, so a stock's lane is "not counted" there, not quiet.
 */
export const PER_STOCK_FROM: Record<string, string> = {
  equity_block: '2026-12-15',
  market_anomaly: '2026-12-15',
  insider_trade: '2026-12-15',
  insider_cluster: '2026-12-15',
  earnings_reaction: '2026-12-15',
};

/** True when a stock's lane has no per-stock count for that day because the kind was not yet tagged to stocks. */
export const notCountedYet = (kind: string, day: string): boolean =>
  !!PER_STOCK_FROM[kind] && day < PER_STOCK_FROM[kind];

/** The day the per-stock kinds began counting toward sectors; sector sums step up here from the counting change alone. */
export const SECTOR_COUNTING_CHANGE = Object.values(PER_STOCK_FROM).sort()[0];

/** The first day any lane holds a count; days before it have no daily counts stored for this stock at all. */
export function firstCounted(lanes: Lane[]): string | null {
  let min: string | null = null;
  for (const l of lanes)
    for (const c of l.cells) if (min == null || c.day < min) min = c.day.slice(0, 10);
  return min;
}
