/**
 * Which of a person's followed stocks stand out today, so their tiles can be wider and come first. A stock stands out when
 * the alert engine has described an unusual move, or the price moved at least BIG_MOVE_PCT. Everything else keeps its order.
 */

import { plainRegimeLabel } from './divergence';
import type { StripRow } from './strip';

export const BIG_MOVE_PCT = 3;

/** One line saying why the stock stands out, or null when it does not. */
export function standout(r: StripRow): string | null {
  if (r.regime?.label) return `${plainRegimeLabel(r.regime.label)}.`;
  const c = r.change_pct;
  if (c != null && Number.isFinite(c) && Math.abs(c) >= BIG_MOVE_PCT) return `${c >= 0 ? 'Up' : 'Down'} ${Math.abs(c).toFixed(1)}%, a large move.`;
  return null;
}

export function orderTiles<T extends StripRow>(rows: readonly T[]): (T & { why: string | null })[] {
  const marked = rows.map((r) => ({ ...r, why: standout(r) }));
  return [...marked.filter((r) => r.why), ...marked.filter((r) => !r.why)];
}

/** "Nothing unusual among your stocks." or how many stand out. */
export function tilesSentence(tiles: readonly { why: string | null }[]): string {
  const n = tiles.filter((t) => t.why).length;
  if (n === 0) return 'Nothing unusual among your stocks.';
  return n === 1 ? 'One of your stocks stands out.' : `${n} of your stocks stand out.`;
}
