/** Shapes and wording for /alt-data (services/api_gateway/routes/alt_data.py). */

export interface FeedHealth {
  feed: string;
  label: string;
  cadence: string;
  status: 'ok' | 'stale' | 'failing' | 'never' | 'off';
  detail: string;
}

export interface Traffic {
  id: string;
  name: string;
  as_of: string;
  per_day: number;
  yoy_pct: number | null;
  weekly: number[];
}

export interface RetailLine {
  naics: string;
  label: string;
  month: string;
  estimate: string;
  yoy_pct: number;
  versus_total_pts: number;
}

export interface SeriesLine {
  key: string;
  label: string;
  as_of: string;
  value: number;
  unit: string;
  change: number | null;
  change_unit: string;
  history: number[];
}

export interface StockAltData {
  ticker: string;
  facts: { feature: string; text: string; as_of: string }[];
  attention: SeriesLine | null;
  downloads: SeriesLine | null;
  readings: { headline: string; occurred_at: string }[];
  note: string;
}

/** A year-on-year change with its unit, or "n/a" where there is no year-earlier figure. */
export const changeText = (line: Pick<SeriesLine, 'change' | 'change_unit'>): string =>
  line.change == null ? 'n/a' : `${signed(line.change)}${line.change_unit === '%' ? '%' : ` ${line.change_unit}`}`;

/** Whether a stock has anything to show. */
export const hasStockData = (d: StockAltData): boolean => d.facts.length > 0 || d.readings.length > 0 || !!d.attention || !!d.downloads;

export interface AltData {
  health: FeedHealth[];
  chokepoints: Traffic[];
  ports: Traffic[];
  retail: { published_at: string; total_yoy_pct: number; lines: RetailLine[] } | null;
  pressure: { vintage: string; months: string[]; values: number[] } | null;
  attention: { day: string; companies: number; top: { ticker: string; article: string; times_usual: number }[] } | null;
  series: SeriesLine[];
  world: SeriesLine[];
  rates: SeriesLine[];
  downloads: SeriesLine[];
  publisher_check: { series: string; compared: number; agreeing: number; largest_gap: number | null }[];
  notes: Record<string, string>;
}

/** A number with its sign, "+0.0" never shown for a value that rounds to zero. */
export const signed = (v: number, decimals = 1): string => {
  const text = v.toFixed(decimals);
  if (Number(text) === 0) return (0).toFixed(decimals);
  return v > 0 ? `+${text}` : text;
};

export const feedTone = (status: FeedHealth['status']): string =>
  status === 'ok' ? 'text-positive' : status === 'off' || status === 'never' ? 'text-ink-mute' : 'text-caution';

export interface FireDay {
  area: string;
  day: string;
  detections: number;
  frp_total: number;
}

export interface KeyedFeeds {
  port_month: string | null;
  ports: { port: string; port_name: string; value_usd: number | null }[];
  fires: FireDay[];
  notes: Record<string, string>;
}

export interface MacroSources {
  from_publishers: string[];
  latest: { indicator: string; source: string; occurred_at: string }[];
  note: string;
}

/** One row per watched area: its newest count and its counts oldest first. */
export function fireAreas(days: FireDay[]): { area: string; day: string; latest: number; history: number[] }[] {
  const byArea = new Map<string, FireDay[]>();
  for (const d of days) byArea.set(d.area, [...(byArea.get(d.area) ?? []), d]);
  return [...byArea].map(([area, rows]) => {
    const ordered = [...rows].sort((a, b) => a.day.localeCompare(b.day));
    const last = ordered[ordered.length - 1];
    return { area, day: last.day, latest: last.detections, history: ordered.map((r) => r.detections) };
  });
}

const PUBLISHERS: Record<string, string> = {
  bls: 'Bureau of Labor Statistics',
  bea: 'Bureau of Economic Analysis',
  nyfed: 'New York Fed',
  federalreserve: 'Federal Reserve Board',
  treasury: 'US Treasury',
  fred: 'FRED',
};

export const publisherName = (source: string): string => PUBLISHERS[source] ?? source;
