/**
 * The live price tape across the top of Markets: the latest reading of each
 * symbol and its change across the readings fetched. Pure, so it is tested
 * without a network.
 */

export interface TapePoint {
  timestamp: string;
  price: number;
}

export interface TapeRow {
  symbol: string;
  price: number;
  /** The move as a percent of the first reading. Null for a rate, which moves in points. */
  changePct: number | null;
  /** The move in percentage points, for a rate only. */
  changePoints: number | null;
  /** How long the readings span, such as "5 hours" or "86 days". Empty with fewer than two readings. */
  span: string;
}

/** Treasury yields: already a percentage, so a percent change of one misleads. */
export const isYieldSymbol = (symbol: string): boolean => /^US\d\dY$/.test(symbol);

/** The time from the first reading to the last, in words. */
export function spanWords(from: string | null | undefined, to: string | null | undefined): string {
  const ms = Date.parse(to ?? '') - Date.parse(from ?? '');
  if (!Number.isFinite(ms) || ms <= 0) return '';
  const hours = ms / 3_600_000;
  if (hours >= 48) return `${Math.round(hours / 24)} days`;
  if (hours >= 1) return `${Math.round(hours)} hour${Math.round(hours) === 1 ? '' : 's'}`;
  const mins = Math.max(1, Math.round(hours * 60));
  return `${mins} minute${mins === 1 ? '' : 's'}`;
}

/** The span most rows share, which the strip states once; a row with another span says its own. */
export function commonSpan(rows: TapeRow[]): string {
  const counts = new Map<string, number>();
  for (const r of rows) if (r.span) counts.set(r.span, (counts.get(r.span) ?? 0) + 1);
  return [...counts.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] ?? '';
}

/** The same request the price charts make, so SWR shares one fetch between them. */
export const TAPE_KEY =
  '/radar/market-series?symbols=SPY,QQQ,DJI,VIX,WTI,BRENT,BTCUSD,ETHUSD,TLT,US30Y,US10Y,US02Y,GLD&limit=60';

/** Symbols in the order the tape shows them. */
export const TAPE_ORDER = ['SPY', 'QQQ', 'DJI', 'VIX', 'WTI', 'BRENT', 'GLD', 'BTCUSD', 'ETHUSD', 'US10Y', 'US02Y'];

export function tapeRows(series: Record<string, TapePoint[]> | undefined, order: string[] = TAPE_ORDER): TapeRow[] {
  if (!series) return [];
  const rows: TapeRow[] = [];
  for (const symbol of order) {
    const pts = (series[symbol] ?? []).filter((p) => Number.isFinite(p.price) && p.price > 0);
    if (!pts.length) continue;
    const first = pts[0].price;
    const last = pts[pts.length - 1].price;
    const moved = pts.length > 1;
    const isYield = isYieldSymbol(symbol);
    rows.push({
      symbol,
      price: last,
      changePct: moved && !isYield ? ((last - first) / first) * 100 : null,
      changePoints: moved && isYield ? last - first : null,
      span: moved ? spanWords(pts[0].timestamp, pts[pts.length - 1].timestamp) : '',
    });
  }
  return rows;
}
