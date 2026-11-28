/**
 * The one freshness line a page shows under its title. Whether an input is late is the backend's call
 * (`/signals/freshness` knows how often each one should arrive); this only picks the inputs the page uses and words them.
 */

export interface FreshnessSource {
  source: string;
  newest: string | null;
  age_sec: number | null;
  stale: boolean;
}

export interface FreshnessRow {
  name: string;
  late: boolean;
  /** "2 days old", or "no data on record". */
  age: string;
  newest: string | null;
}

export interface FreshnessView {
  tone: 'ok' | 'late' | 'unknown';
  text: string;
  rows: FreshnessRow[];
}

/** The backend's input names in words a reader knows. */
const NAMES: Record<string, string> = {
  'live bars': 'live prices',
  'daily history': 'daily prices',
  'option chains': 'options data',
  'large option prints': 'large option trades',
  'short interest': 'short-selling reports',
  filings: 'company filings',
  'insider trades': 'insider trades',
  news: 'news',
  model: 'the nightly model',
  'reaction study': 'the reaction study',
  'signal board': 'the signal board',
  'trade ideas': 'trade ideas',
};

export function ageWords(sec: number | null | undefined): string {
  if (sec == null || !Number.isFinite(sec) || sec < 0) return 'no data on record';
  if (sec < 90) return 'just now';
  if (sec < 3600) return `${Math.round(sec / 60)} minutes old`;
  if (sec < 36 * 3600) return `${Math.round(sec / 3600)} hour${Math.round(sec / 3600) === 1 ? '' : 's'} old`;
  return `${Math.round(sec / 86400)} days old`;
}

const list = (parts: string[]) => (parts.length <= 1 ? (parts[0] ?? '') : `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}`);

/**
 * `wanted` is the backend's names for what the page shows. `modelDay` is the day the model's data runs to, when the page
 * leans on the model. An input the backend did not report counts as unknown, never as current.
 */
export function freshnessView(sources: readonly FreshnessSource[] | null | undefined, wanted: readonly string[], modelDay?: string | null): FreshnessView {
  const lead = modelDay ? `Model data to ${modelDay.slice(0, 10)}. ` : '';
  if (!sources) return { tone: 'unknown', text: `${lead}How old the other inputs are cannot be read just now.`, rows: [] };
  const rows = wanted.map((w) => {
    const s = sources.find((x) => x.source === w);
    return { name: NAMES[w] ?? w, late: !s || s.stale, age: ageWords(s?.age_sec), newest: s?.newest ?? null };
  });
  const late = rows.filter((r) => r.late);
  if (late.length === 0) return { tone: 'ok', text: `${lead}Everything this page uses is arriving on time.`, rows };
  const named = late.slice(0, 3).map((r) => `${r.name} (${r.age})`);
  if (late.length > 3) named.push(`${late.length - 3} more`);
  return { tone: 'late', text: `${lead}Running late: ${list(named)}.`, rows };
}
