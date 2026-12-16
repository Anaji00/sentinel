/**
 * Types and small pure helpers for the morning page (reports/Everyday reader features - 16 Dec.md): the "what's coming" timeline,
 * the headline check and local money. The API is services/api_gateway/routes/everyday.py.
 */

export type ComingKind = 'earnings' | 'release' | 'fomc' | 'auction';
export type Importance = 'high' | 'normal' | 'low';

export interface ComingEntry {
  date: string;
  kind: ComingKind;
  title: string;
  detail: string;
  time: string | null;
  importance: Importance;
  ticker: string | null;
  url: string | null;
}

export interface ComingDay {
  date: string;
  entries: ComingEntry[];
}

export interface Coming {
  from: string;
  to: string;
  sources: Record<string, 'ok' | 'missing'>;
  days: ComingDay[];
  just_out: ComingDay[];
}

export type HeadlineStatus = 'flagged' | 'checks_out' | 'pending' | 'not_judged';

export interface HeadlineFinding {
  check: 'stated_move' | 'move_word' | 'number' | 'hedge';
  verdict: 'held' | 'shrank' | 'reversed' | 'overstated' | 'pending' | 'unsupported_number' | 'dropped_hedge';
  text: string;
}

export interface HeadlineItem {
  event_id: string;
  occurred_at: string | null;
  source: string | null;
  headline: string;
  url: string | null;
  ticker: string | null;
  status: HeadlineStatus;
  findings: HeadlineFinding[];
}

export interface HeadlineChecks {
  as_of: string;
  hours: number;
  counts: Record<HeadlineStatus, number>;
  items: HeadlineItem[];
}

export interface CountyRow {
  fips: string;
  name: string;
  amount: number;
  population: number | null;
  per_capita: number | null;
  change_pct: number | null;
}

export interface Counties {
  state: string;
  state_name: string;
  fiscal_year: number;
  counties: CountyRow[];
  source: string;
  basis: string;
}

export interface AwardRow {
  award_id: string | null;
  recipient: string;
  amount: number;
  agency: string | null;
  description: string;
  start_date: string | null;
  url: string | null;
}

export interface CountyDetail {
  fips: string;
  state: string;
  state_name: string;
  fiscal_year: number;
  name: string | null;
  amount: number | null;
  population: number | null;
  per_capita: number | null;
  change_pct: number | null;
  rank: { per_capita: number; total: number; of: number } | null;
  agencies: { agency: string; code: string | null; amount: number }[];
  contracts: AwardRow[];
  grants: AwardRow[];
  sources: Record<string, 'ok' | 'missing'>;
}

export type RaiseCategory = 'private_equity' | 'venture' | 'hedge' | 'real_estate' | 'other_fund' | 'company';

export interface RaiseRow {
  accession: string;
  name: string;
  city: string | null;
  file_date: string | null;
  amendment: boolean;
  category: RaiseCategory | null;
  label: string | null;
  industry: string | null;
  fund_type: string | null;
  amount_sold: number | null;
  offering_amount: number | null;
  investors: number | null;
  url: string;
}

export interface Raises {
  state: string;
  state_name: string;
  from: string;
  to: string;
  total_filed: number;
  listed: number;
  details_pending: number;
  summary: {
    by_city: { city: string; count: number; amount_sold: number }[];
    by_category: { category: RaiseCategory; label: string; count: number; amount_sold: number }[];
  };
  rows: RaiseRow[];
  basis: string;
}

/** Postal code and name for the 50 states, DC and Puerto Rico, alphabetical by name: the picker's list. */
export const STATES: [string, string][] = [
  ['AL', 'Alabama'], ['AK', 'Alaska'], ['AZ', 'Arizona'], ['AR', 'Arkansas'], ['CA', 'California'], ['CO', 'Colorado'],
  ['CT', 'Connecticut'], ['DE', 'Delaware'], ['DC', 'District of Columbia'], ['FL', 'Florida'], ['GA', 'Georgia'], ['HI', 'Hawaii'],
  ['ID', 'Idaho'], ['IL', 'Illinois'], ['IN', 'Indiana'], ['IA', 'Iowa'], ['KS', 'Kansas'], ['KY', 'Kentucky'], ['LA', 'Louisiana'],
  ['ME', 'Maine'], ['MD', 'Maryland'], ['MA', 'Massachusetts'], ['MI', 'Michigan'], ['MN', 'Minnesota'], ['MS', 'Mississippi'],
  ['MO', 'Missouri'], ['MT', 'Montana'], ['NE', 'Nebraska'], ['NV', 'Nevada'], ['NH', 'New Hampshire'], ['NJ', 'New Jersey'],
  ['NM', 'New Mexico'], ['NY', 'New York'], ['NC', 'North Carolina'], ['ND', 'North Dakota'], ['OH', 'Ohio'], ['OK', 'Oklahoma'],
  ['OR', 'Oregon'], ['PA', 'Pennsylvania'], ['PR', 'Puerto Rico'], ['RI', 'Rhode Island'], ['SC', 'South Carolina'],
  ['SD', 'South Dakota'], ['TN', 'Tennessee'], ['TX', 'Texas'], ['UT', 'Utah'], ['VT', 'Vermont'], ['VA', 'Virginia'],
  ['WA', 'Washington'], ['WV', 'West Virginia'], ['WI', 'Wisconsin'], ['WY', 'Wyoming'],
];
const STATE_CODES = new Set(STATES.map(([c]) => c));

/** The reader's place lives in their browser only (the server never stores it). */
export const PLACE_KEY = 'sentinel:morning:place';

export interface Place {
  state: string;
  county: string | null;
}

export function parsePlace(raw: string | null | undefined): Place | null {
  if (!raw) return null;
  try {
    const v = JSON.parse(raw) as Partial<Place>;
    const state = typeof v.state === 'string' ? v.state.toUpperCase() : '';
    if (!STATE_CODES.has(state)) return null;
    const county = typeof v.county === 'string' && /^\d{5}$/.test(v.county) ? v.county : null;
    return { state, county };
  } catch {
    return null;
  }
}

/** "$1.2 billion", "$850 million", "$42,000": money in words a reader skims. */
export function moneyWords(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return 'not stated';
  const a = Math.abs(v);
  const sign = v < 0 ? '-' : '';
  if (a >= 1e12) return `${sign}$${(a / 1e12).toFixed(1)} trillion`;
  if (a >= 1e9) return `${sign}$${(a / 1e9).toFixed(a >= 1e10 ? 0 : 1)} billion`;
  if (a >= 1e6) return `${sign}$${(a / 1e6).toFixed(a >= 1e7 ? 0 : 1)} million`;
  return `${sign}$${Math.round(a).toLocaleString('en-US')}`;
}

export function pctWords(v: number | null | undefined): string | null {
  if (v == null || !Number.isFinite(v)) return null;
  if (Math.abs(v) < 0.05) return 'about the same as the year before';
  return `${v > 0 ? 'up' : 'down'} ${Math.abs(v).toFixed(1)}% on the year before`;
}

export const KIND_WORDS: Record<ComingKind, string> = {
  earnings: 'Results',
  release: 'Economy',
  fomc: 'The Fed',
  auction: 'Treasury auction',
};

export const STATUS_WORDS: Record<HeadlineStatus, string> = {
  flagged: 'Says more than we can back',
  checks_out: 'Checks out',
  pending: 'Too early to tell',
  not_judged: 'Nothing to check',
};

export const VERDICT_WORDS: Record<HeadlineFinding['verdict'], string> = {
  held: 'Held at the close',
  shrank: 'Move shrank by the close',
  reversed: 'Reversed by the close',
  overstated: 'Strong word, small move',
  pending: 'Session still open',
  unsupported_number: 'Figure not in the text',
  dropped_hedge: 'Stated more firmly than the story',
};

/** Which entries a day shows before "and N more": everything important, then the rest up to `limit`. */
export function visibleEntries(entries: ComingEntry[], limit: number): { shown: ComingEntry[]; hidden: number } {
  const important = entries.filter((e) => e.importance === 'high');
  const rest = entries.filter((e) => e.importance !== 'high');
  const shown = [...important, ...rest.slice(0, Math.max(0, limit - important.length))];
  const order = new Map(entries.map((e, i) => [e, i]));
  shown.sort((a, b) => (order.get(a) ?? 0) - (order.get(b) ?? 0));
  return { shown, hidden: entries.length - shown.length };
}

/** Sources the response names as missing, in words ("the Fed calendar, Treasury auctions"); empty when all answered. */
const SOURCE_WORDS: Record<string, string> = {
  earnings: 'company results', releases: 'economic releases', fomc: 'the Fed calendar', auctions: 'Treasury auctions',
  just_out: 'recent results', counties: 'county totals', detail: 'agencies and awards',
};

export function missingSources(sources: Record<string, string> | undefined): string {
  return Object.entries(sources ?? {})
    .filter(([, s]) => s !== 'ok')
    .map(([k]) => SOURCE_WORDS[k] ?? k)
    .join(', ');
}
