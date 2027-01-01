import type { NormalizedEvent } from './types';

/** Set by enrichment on a bet too small to matter, only under BIG_BETS_JOINED. Hundreds an hour would push the big ones off the list. */
const QUIET_TAG = 'quiet_bet';

export function withoutQuietBets<T extends NormalizedEvent>(events: readonly T[]): T[] {
  return events.filter((e) => !e.tags?.includes(QUIET_TAG));
}

/** Set by enrichment on a big bet and on a market's big volume (BIG_BETS_JOINED). Its headline already adds up the market's last 24 hours. */
const FLOW_TAG = 'bet_flow';

function flowKey(e: NormalizedEvent): string | null {
  if (!e.tags?.includes(FLOW_TAG)) return null;
  const row = e as NormalizedEvent & { domain_data?: Record<string, unknown> | null; primary_entity_id?: string | null };
  const data = (e.prediction_market_data ?? row.domain_data ?? {}) as Record<string, unknown>;
  const market = data.market_id ?? row.primary_entity_id;
  if (!market) return null;
  // Kalshi gives no side, and its `outcome` is a label of ours.
  const side = e.source === 'kalshi' ? [] : [data.question, data.outcome, data.taker_side];
  return [e.source, market, ...side].join('|');
}

/** One line per market and side: the newest, whose headline holds the day's total. Takes events newest first. */
export function oneLinePerFlow<T extends NormalizedEvent>(newestFirst: readonly T[]): T[] {
  const seen = new Set<string>();
  return newestFirst.filter((e) => {
    const key = flowKey(e);
    if (key == null) return true;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}
