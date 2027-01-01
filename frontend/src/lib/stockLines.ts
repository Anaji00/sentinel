import type { NormalizedEvent } from './types';

/** Set by enrichment on a stock's block and option trades only under STOCK_ONE_LINE_A_DAY. Such a headline counts the stock's trades so far that day. */
const LINE_TAG = 'stock_line';

const newYorkDay = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' });

/** A filter that keeps the first tagged event of each stock and New York day. Use it on events sorted newest first. */
export function oneLinePerStockDay(): (e: NormalizedEvent) => boolean {
  const seen = new Set<string>();
  return (e) => {
    if (!e.tags?.includes(LINE_TAG)) return true;
    const stock = e.financial_data?.ticker ?? e.primary_entity_id ?? e.primary_entity?.id;
    const at = new Date(e.occurred_at);
    if (!stock || Number.isNaN(at.getTime())) return true;
    const key = `${stock}|${newYorkDay.format(at)}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  };
}
