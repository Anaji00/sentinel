import { formatNumber } from './format';

/**
 * Types and small pure helpers for the morning page (reports/Everyday reader features - 16 Dec.md): the "what's coming" timeline,
 * the headline check and local money. The API is services/api_gateway/routes/everyday.py.
 */

/** How the server holds a source: read (ok), not yet collected by the everyday job, could not be read (missing), or given up on
 * after repeated failures (unavailable). */
export type SourceState = 'ok' | 'not_collected' | 'missing' | 'unavailable';

export type ComingKind = 'earnings' | 'release' | 'fomc' | 'auction' | 'trial' | 'fda';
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
  sources: Record<string, SourceState>;
  collected_at: Record<string, string | null>;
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

/** One recipient got more than half a county's federal money in the year: who, how much, and its largest award there. */
export interface OneAward {
  recipient: string;
  amount: number;
  share_pct: number;
  award_id: string | null;
  agency: string | null;
  url: string | null;
}

export type CountySort = 'total' | 'per_resident';

export interface CountyRow {
  fips: string;
  name: string;
  amount: number;
  population: number | null;
  per_capita: number | null;
  change_pct: number | null;
  /** Its detail has been read, so whether one recipient dominates is known. */
  checked?: boolean;
  one_award?: OneAward | null;
  per_capita_without_one_award?: number | null;
}

export interface Counties {
  state: string;
  state_name: string;
  fiscal_year: number;
  sort: CountySort;
  checked: number;
  status: SourceState;
  collected_at: string | null;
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
  recipients: { name: string; amount: number }[];
  checked: boolean;
  one_award: OneAward | null;
  sources: Record<string, SourceState>;
  collected_at: string | null;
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
  status: SourceState;
  collected_at: string | null;
  from: string | null;
  to: string | null;
  total_filed: number | null;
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
export interface StakeRow {
  accession: string | null;
  cik: string;
  ticker: string | null;
  company: string | null;
  form: string;
  activist: boolean;
  amendment: boolean;
  holder: string | null;
  pct: number | null;
  prior_pct: number | null;
  filed: string | null;
  occurred_at: string | null;
  url: string | null;
  city: string | null;
  zip: string | null;
}

export interface Stakes {
  state: string;
  state_name: string;
  status: SourceState;
  days: number;
  filings: number;
  addresses_pending: number;
  basis: string;
  summary: {
    by_city: { city: string; filings: number; activist: number; companies: number }[];
    activist: number;
    passive: number;
    companies: number;
  };
  rows: StakeRow[];
}

export interface JobCounty {
  fips: string;
  name: string;
  month: string;
  rate: number | null;
  rate_year_ago: number | null;
  change: number | null;
  labor_force: number | null;
  unemployed: number | null;
  prelim: boolean;
  series: { month: string; rate: number | null }[];
}

export interface Jobs {
  state: string;
  state_name: string;
  status: SourceState;
  collected_at: string | null;
  latest_month: string | null;
  year_ago_month: string | null;
  year_ago_reported: boolean | null;
  months: string[];
  counties: JobCounty[];
  source: string;
  basis: string;
}

/** /everyday/local/companies (17 Dec 2026): companies with a numbers card whose EDGAR business address is in the state. */
export interface CompanyItem {
  at: string | null;
  headline: string | null;
  form: string | null;
  url: string | null;
}

export interface LocalCompany {
  ticker: string;
  cik: string;
  name: string | null;
  city: string | null;
  zip: string | null;
  next_report: { date: string | null; hour: string | null } | null;
  filings: CompanyItem[];
  insider_trades: CompanyItem[];
}

export interface LocalCompanies {
  state: string;
  state_name: string;
  status: SourceState;
  days: number;
  city: string | null;
  companies_in_state: number;
  by_city: { city: string; companies: number }[];
  rows: LocalCompany[];
  basis: string;
}

/** "Reports 28 Jan (before the open)", or null without a listed date. */
export function reportWords(n: LocalCompany['next_report']): string | null {
  if (!n?.date) return null;
  const d = new Date(`${n.date.slice(0, 10)}T12:00:00Z`);
  if (Number.isNaN(d.getTime())) return null;
  const day = d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' });
  const when = n.hour === 'bmo' ? ' (before the open)' : n.hour === 'amc' ? ' (after the close)' : '';
  return `Reports ${day}${when}`;
}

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

/** Saved as "TX" or "TX:48453". */
export function placeText(p: Place): string {
  return p.county ? `${p.state}:${p.county}` : p.state;
}

export function parsePlace(raw: string | null | undefined): Place | null {
  const m = /^([A-Za-z]{2})(?::(\S*))?$/.exec((raw ?? '').trim());
  if (!m) return null;
  const state = m[1].toUpperCase();
  if (!STATE_CODES.has(state)) return null;
  const county = m[2] && /^\d{5}$/.test(m[2]) ? m[2] : null;
  return { state, county };
}

/** "$1.2 billion", "$850 million", "$42,000": money in words a reader skims. */
export function moneyWords(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return 'not stated';
  const a = Math.abs(v);
  const sign = v < 0 ? '-' : '';
  if (a >= 1e12) return `${sign}$${(a / 1e12).toFixed(1)} trillion`;
  if (a >= 1e9) return `${sign}$${(a / 1e9).toFixed(a >= 1e10 ? 0 : 1)} billion`;
  if (a >= 1e6) return `${sign}$${(a / 1e6).toFixed(a >= 1e7 ? 0 : 1)} million`;
  return `${sign}$${formatNumber(Math.round(a), { decimals: 0 })}`;
}

/** "58% went to one recipient, Fisher Sand & Gravel Co (largest award W912…, Department of Homeland Security)". */
export function oneAwardWords(o: OneAward): string {
  const award = o.award_id ? ` (largest award ${o.award_id}${o.agency ? `, ${o.agency}` : ''})` : '';
  return `${Math.round(o.share_pct)}% went to one recipient, ${o.recipient}${award}`;
}

export function pctWords(v: number | null | undefined): string | null {
  if (v == null || !Number.isFinite(v)) return null;
  if (Math.abs(v) < 0.05) return 'about the same as the year before';
  return `${v > 0 ? 'up' : 'down'} ${Math.abs(v).toFixed(1)}% on the year before`;
}

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];

/** "2026-10" -> "October 2026". */
export function monthWords(ym: string | null | undefined): string {
  const m = /^(\d{4})-(\d{2})$/.exec(ym ?? '');
  const i = m ? Number(m[2]) - 1 : -1;
  return m && i >= 0 && i < 12 ? `${MONTHS[i]} ${m[1]}` : 'the latest month';
}

/** An unemployment-rate change in percentage points, in words; null when there is none to compare. */
export function rateChangeWords(v: number | null | undefined): string | null {
  if (v == null || !Number.isFinite(v)) return null;
  if (Math.abs(v) < 0.05) return 'unchanged on a year earlier';
  return `${v > 0 ? 'up' : 'down'} ${formatNumber(Math.abs(v), { decimals: 1 })} points on a year earlier`;
}

/** "28.93% of the class (was 26.69%)". */
export function stakeWords(r: Pick<StakeRow, 'pct' | 'prior_pct'>): string {
  if (r.pct == null) return 'stake not stated';
  const was = r.prior_pct != null ? ` (was ${formatNumber(r.prior_pct, { decimals: 2 })}%)` : '';
  return `${formatNumber(r.pct, { decimals: 2 })}% of the class${was}`;
}

export function formWords(r: Pick<StakeRow, 'activist' | 'amendment'>): string {
  return `${r.activist ? 'activist (13D)' : 'passive (13G)'}${r.amendment ? ', update' : ''}`;
}

export const KIND_WORDS: Record<ComingKind, string> = {
  earnings: 'Results',
  release: 'Economy',
  fomc: 'The Fed',
  auction: 'Treasury auction',
  trial: 'Drug trial',
  fda: 'FDA advisers',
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

/** Sources in the given states, in words ("the Fed calendar, Treasury auctions"); empty when none. By default the ones that could
 * not be read (missing, or given up on); pass ['not_collected'] for the ones the job has not collected yet. */
const SOURCE_WORDS: Record<string, string> = {
  earnings: 'company results', releases: 'BEA release dates', bls: 'BLS release dates (jobs, CPI, PPI)', fomc: 'the Fed calendar', auctions: 'Treasury auctions',
  just_out: 'recent results', counties: 'county totals', detail: 'agencies and awards',
};

export function missingSources(
  sources: Record<string, string> | undefined,
  states: SourceState[] = ['missing', 'unavailable'],
): string {
  return Object.entries(sources ?? {})
    .filter(([, s]) => (states as string[]).includes(s))
    .map(([k]) => SOURCE_WORDS[k] ?? k)
    .join(', ');
}
