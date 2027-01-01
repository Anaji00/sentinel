/**
 * The one number each page opens with, and the words around it. Pure: the components fetch, these decide
 * what is said, so a headline never claims more than the data under it.
 */

import { formatNumber } from './format';
import type { SessionState } from './marketSession';
import { MAX_WEEKDAYS_BEHIND, newYorkDay, weekdaysBetween } from './regimeStrip';

export type HeadlineTone = 'positive' | 'negative' | 'neutral';

export interface HeadlineView {
  /** Words before the figure, when the headline is a full sentence. */
  before?: string;
  value: string;
  label: string;
  detail: string;
  tone: HeadlineTone;
}

interface BoardRowLike {
  net: number;
  confidence?: string | null;
}

/** " Model data to 2026-11-25." and, when it is more than 2 weekdays old, that it is out of date. Empty without a date. */
export function modelDataNote(modelAsOf: string | null | undefined, now: Date): string {
  const day = modelAsOf?.slice(0, 10);
  if (!day) return ' The model date is not available.';
  const stale = weekdaysBetween(day, newYorkDay(now)) > MAX_WEEKDAYS_BEHIND;
  return ` Model data to ${day}${stale ? ', which is out of date' : ''}.`;
}

/**
 * Calls: how many stocks have strong evidence leaning one way. It never says "today": the model behind the board can be
 * days old after a gap, so the detail names the date its data runs to.
 */
export function callsHeadline(board: readonly BoardRowLike[] | null | undefined, modelAsOf: string | null | undefined, now: Date): HeadlineView | null {
  if (!board) return null;
  const strong = board.filter((r) => r.confidence === 'higher' && r.net !== 0);
  const up = strong.filter((r) => r.net > 0).length;
  const down = strong.length - up;
  if (strong.length === 0) {
    return { value: '0', label: 'stocks with strong evidence', detail: `Nothing leans one way with strong evidence.${modelDataNote(modelAsOf, now)}`, tone: 'neutral' };
  }
  return {
    value: String(strong.length),
    label: strong.length === 1 ? 'stock with strong evidence' : 'stocks with strong evidence',
    detail: `${up} point up, ${down} point down. Tap one to see why.${modelDataNote(modelAsOf, now)}`,
    tone: up === down ? 'neutral' : up > down ? 'positive' : 'negative',
  };
}

const REGIME_WORD: Record<string, string> = { calm: 'A calm market', stressed: 'A stressed market', panic: 'A panicking market' };

/**
 * Markets: where the S&P 500 is and what kind of market it is. The move is against the previous close during the session and
 * against the last close at any other time (after hours, pre-market, weekends), so only an open market says "today". The
 * server says which session the figure belongs to (`spy_session`); the browser clock is the fallback for an older reply.
 */
export function marketHeadline(
  pulse: { spy_change_pct?: number | null; regime?: string | null; spy_session?: string | null } | null | undefined,
  clockSession: SessionState,
): HeadlineView | null {
  if (!pulse || pulse.spy_change_pct == null) return null;
  const pct = pulse.spy_change_pct;
  const sign = pct > 0 ? '+' : pct < 0 ? '−' : '';
  return {
    value: `${sign}${Math.abs(pct).toFixed(2)}%`,
    label: (pulse.spy_session ? pulse.spy_session === 'regular' : clockSession === 'open') ? 'S&P 500 today' : 'S&P 500 since the last close',
    detail: pulse.regime ? `${REGIME_WORD[pulse.regime] ?? pulse.regime}.` : 'Market mood not measured.',
    tone: pct > 0 ? 'positive' : pct < 0 ? 'negative' : 'neutral',
  };
}

/** The same reading as one sentence, for the page's largest words: "The S&P 500 is up 0.42% today". */
export function marketClaim(v: HeadlineView | null): HeadlineView | null {
  if (!v) return null;
  const size = v.value.replace(/^[+−]/, '');
  return {
    ...v,
    before: 'The S&P 500 is',
    value: v.tone === 'neutral' ? 'unchanged' : `${v.tone === 'positive' ? 'up' : 'down'} ${size}`,
    label: v.label.replace(/^S&P 500 /, ''),
  };
}

/** Intel: how many conflict zones are in the news, and how many tracked ships have gone dark. */
/** A stretch of water the ship feed hears nobody from (/vessels/live). */
export interface UnheardArea {
  area: string;
  last_heard_at: string | null;
}

/** " The live feed hears no ship in Taiwan Strait or Suez Canal, so none can be seen going silent there." Empty when every area is heard. The map can still
 *  show ships there: the free tracker's positions never reach the check for silent ships. */
export function notHeardNote(areas: UnheardArea[] | null | undefined): string {
  if (!areas?.length) return '';
  const names = areas.map((a) => a.area);
  const list = names.length > 1 ? `${names.slice(0, -1).join(', ')} or ${names[names.length - 1]}` : names[0];
  return ` The live feed hears no ship in ${list}, so none can be seen going silent there.`;
}

export function intelHeadline(
  zones: number | null | undefined,
  tracked: number | null | undefined,
  dark: number | null | undefined,
  notHeard?: UnheardArea[] | null,
): HeadlineView | null {
  if (zones == null) return null;
  const ships =
    tracked != null && dark != null && tracked > 0
      ? `${formatNumber(dark, { decimals: 0 })} of ${formatNumber(tracked, { decimals: 0 })} tracked ships have stopped reporting their position.${notHeardNote(notHeard)}`
      : 'Ship tracking is not reporting right now.';
  return {
    value: String(zones),
    label: zones === 1 ? 'conflict zone in the news' : 'conflict zones in the news',
    detail: ships,
    tone: zones > 0 ? 'negative' : 'neutral',
  };
}
