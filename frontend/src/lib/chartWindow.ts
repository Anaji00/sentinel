/**
 * What happened in a stretch of a price chart someone dragged across: the stock's move, the S&P 500's move over the same
 * bars, and the stored events inside it. It says what happened around the move and never what caused it.
 */

import type { Bar, FrameKey } from './candles';
import { barDay, type PlacedEvent } from './events';

export interface ChartWindow {
  from: number;
  to: number;
  /** The stock's move from the close of the first bar to the close of the last, in percent. */
  movePct: number;
  /** The S&P 500 over the same two moments, or null when its bars do not cover them. */
  marketPct: number | null;
  events: PlacedEvent[];
}

/** The close of the bar at the same moment: the exact timestamp, else the same calendar day. */
function closeAt(bars: readonly Bar[], ts: string, frame: FrameKey): number | null {
  const exact = bars.find((b) => b.ts === ts);
  if (exact) return exact.close;
  if (frame !== '1d' && frame !== '1w') return null;
  const day = barDay(ts, frame);
  return bars.find((b) => barDay(b.ts, frame) === day)?.close ?? null;
}

/** Null unless the stretch covers at least two bars. The ends may be given in either order. */
export function chartWindow(
  bars: readonly Bar[],
  placed: readonly PlacedEvent[],
  a: number,
  b: number,
  frame: FrameKey,
  market?: readonly Bar[] | null,
): ChartWindow | null {
  const last = bars.length - 1;
  const from = Math.max(0, Math.min(last, Math.min(a, b)));
  const to = Math.max(0, Math.min(last, Math.max(a, b)));
  if (to <= from || !(bars[from]?.close > 0)) return null;
  const start = market ? closeAt(market, bars[from].ts, frame) : null;
  const end = market ? closeAt(market, bars[to].ts, frame) : null;
  return {
    from,
    to,
    movePct: (bars[to].close / bars[from].close - 1) * 100,
    marketPct: start && end ? (end / start - 1) * 100 : null,
    // Events on the first bar belong to the day the stretch starts from, so they count.
    events: placed.filter((e) => e.i >= from && e.i <= to),
  };
}

const NOUN: Record<PlacedEvent['kind'], [string, string]> = {
  earnings: ['earnings date', 'earnings dates'],
  filing: ['filing', 'filings'],
  alert: ['alert', 'alerts'],
};

/** "2 filings and 1 alert", counting every event behind a marker. Empty with none. */
export function eventTally(events: readonly PlacedEvent[]): string {
  const n = new Map<PlacedEvent['kind'], number>();
  for (const e of events) n.set(e.kind, (n.get(e.kind) ?? 0) + e.count);
  const parts = (['earnings', 'filing', 'alert'] as const).filter((k) => n.has(k)).map((k) => `${n.get(k)} ${NOUN[k][n.get(k) === 1 ? 0 : 1]}`);
  return parts.length <= 1 ? (parts[0] ?? '') : `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}`;
}

const move = (v: number) => `${v >= 0 ? 'up' : 'down'} ${Math.abs(v).toFixed(1)}%`;

/** The stretch in two or three sentences. `name` is the ticker. */
export function windowSentence(w: ChartWindow, name: string, fromWords: string, toWords: string): string {
  const parts = [`From ${fromWords} to ${toWords}, ${name} was ${move(w.movePct)}.`];
  if (w.marketPct != null) parts.push(`The S&P 500 was ${move(w.marketPct)} over the same stretch.`);
  const tally = eventTally(w.events);
  parts.push(tally ? `Recorded in this period: ${tally}.` : 'Nothing is recorded for this stretch, which does not mean nothing happened.');
  return parts.join(' ');
}
