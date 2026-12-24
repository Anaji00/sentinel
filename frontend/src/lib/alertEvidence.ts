/**
 * The events one alert cites (GET /correlations/{id}/evidence) and the counts carried on the list, as plain sentences.
 * A figure the alert does not carry reads as not recorded or is left out, never as zero.
 */

import { formatNumber } from './format';

/** Counts on the alert itself. Null means the alert does not carry the figure. */
export interface AlertSupport {
  events: number | null;
  distinct_events: number | null;
  sources: number | null;
  repeats: number | null;
  probation: boolean;
  order: 'evidence_first' | 'trigger_first' | 'mixed' | null;
  gap_minutes: number | null;
}

/** What this kind of alert has done before, or why there is no record. Written once, on the server, for every channel. */
export interface RecordLine {
  text: string;
  judged: boolean;
  days: number | null;
}
export interface AlertRecord {
  size: RecordLine;
  chance: RecordLine;
}

export interface StoryFact {
  what: string;
  who: string | null;
  ticker: string | null;
  direction: string | null;
  status: string | null;
}

export interface CitedEvent {
  event_id: string;
  role: 'trigger' | 'supporting';
  stored: boolean;
  kind: string | null;
  source: string | null;
  copies: number | null;
  occurred_at: string | null;
  date_only: boolean;
  minutes_from_trigger: number | null;
  headline: string | null;
  entity: string | null;
  url: string | null;
  facts: StoryFact[];
  numbers: string[];
  disputed_by: string[];
}

export interface AlertEvidence {
  correlation_id: string;
  /** Why no stored event set the alert off; null when one did. Absent from an older server. */
  basis?: string | null;
  /** What the cited ids name. Absent from an older server, which knew only events. */
  cites?: 'events' | 'alerts';
  items: CitedEvent[];
  stored: number;
  missing: number;
  support: AlertSupport;
  rarity: { weeks_matched: number; weeks_checked: number } | null;
}

/** Only a stored alert has events to open: a model's hypothesis carries an id of its own making. */
export function hasStoredEvidence(correlationId: string): boolean {
  return /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(correlationId);
}

/** "3 hours", from minutes, without a sign. */
export function spanWords(minutes: number): string {
  const m = Math.abs(minutes);
  const [n, unit] = m < 90 ? [Math.round(m), 'minute'] : m < 48 * 60 ? [Math.round(m / 60), 'hour'] : [Math.round(m / 1440), 'day'];
  return `${formatNumber(n, { decimals: 0 })} ${unit}${n === 1 ? '' : 's'}`;
}

/** Where an event sits against the trigger. */
export function gapWords(e: Pick<CitedEvent, 'role' | 'stored' | 'date_only' | 'minutes_from_trigger'>): string {
  if (e.role === 'trigger') return 'set off the alert';
  if (e.minutes_from_trigger == null) return e.stored && e.date_only ? 'date only, so the order is not known' : 'time against the trigger not known';
  if (e.minutes_from_trigger === 0) return 'at the same time as the trigger';
  return `${spanWords(e.minutes_from_trigger)} ${e.minutes_from_trigger < 0 ? 'before' : 'after'} the trigger`;
}

/** The counts under an alert, in one line; empty when the alert carries none. */
export function supportLine(s: AlertSupport | null | undefined): string {
  if (!s) return '';
  const parts: string[] = [];
  const events = s.distinct_events ?? s.events;
  if (events != null) parts.push(`${events} supporting event${events === 1 ? '' : 's'}`);
  if (s.sources != null) parts.push(`${s.sources} separate source${s.sources === 1 ? '' : 's'}`);
  if (s.order === 'evidence_first') parts.push('evidence came before the trigger');
  if (s.order === 'trigger_first') parts.push('evidence came after the trigger');
  if (s.order === 'mixed') parts.push('evidence came both before and after the trigger');
  if (s.repeats) parts.push(`${s.repeats} similar alert${s.repeats === 1 ? '' : 's'} just before this one`);
  if (s.probation) parts.push('a new rule, still on trial');
  return parts.length > 0 ? `${parts.join(' · ')}.` : '';
}

const STATUS: Record<string, string> = { planned: 'planned', possible: 'possible, not confirmed', denied: 'denied' };

/** Kinds whose direction is not "up" or "down" to a reader (shared/utils/headline_facts.py). */
const SPECIAL: Record<string, string> = {
  'deal:down': 'deal called off or blocked',
  'legal:up': 'sued or under investigation',
  'legal:down': 'legal case dropped',
  'policy_rate:': 'policy rate held',
  'regulator_decision:up': 'approved by a regulator',
  'regulator_decision:down': 'refused by a regulator',
  'sanctions:up': 'new or tighter sanctions',
  'sanctions:down': 'sanctions eased',
  'ceasefire:down': 'ceasefire broken or refused',
};
/** "Up" on any other kind only says that it happened: a deal, a contract, a buyback, a ceasefire. */
const DIRECTIONAL = new Set(['dividend', 'earnings', 'economic_data', 'guidance', 'output', 'policy_rate', 'price_move', 'price_target', 'rating', 'stake', 'tariff']);

/** A headline's stated fact: "guidance down, Acme (possible, not confirmed)". A status that is missing is said, not assumed. */
export function factWords(f: StoryFact): string {
  const way = f.direction === 'up' || f.direction === 'down' ? f.direction : '';
  const what = SPECIAL[`${f.what}:${way}`] ?? `${f.what.replace(/_/g, ' ')}${way && DIRECTIONAL.has(f.what) ? ` ${way}` : ''}`;
  const who = f.who ?? f.ticker;
  const status = f.status === 'happened' ? '' : ` (${(f.status && STATUS[f.status]) || 'status not known'})`;
  return `${what}${who ? `, ${who}` : ''}${status}`;
}

/** Context only: it says how common the match is for this stock, and nothing about the price. */
export function rarityLine(r: AlertEvidence['rarity']): string {
  if (!r) return '';
  return `This rule would also have matched this stock in ${r.weeks_matched} of the last ${r.weeks_checked} weeks.`;
}
