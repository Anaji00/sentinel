/** The paper trader's record: how positions were closed, and its value after the costs the paper account leaves out. */
import { formatCurrency } from './format';

export type NetEquityRow = { day: string; equity: number | null; net_equity: number | null; complete: boolean; unmeasured: string[] | null };

/** The practice account's result after costs, split into the market's part and the rest (shared/utils/market_part.py). All `_pct` fields are percentages. */
export type MarketPart =
  | { status: 'too_few'; moves: number; needed: number }
  | {
      status: 'ok';
      moves: number;
      first_day: string;
      last_day: string;
      account_pct: number;
      market_pct: number;
      market_part_pct: number;
      rest_pct: number;
      rest_low_pct: number;
      rest_high_pct: number;
      beyond_luck: boolean;
      costs_complete: boolean;
    };

const signed = (n: number) => `${n > 0 ? '+' : n < 0 ? '−' : ''}${Math.abs(n).toFixed(2)}%`;

/** The split in sentences. The rest is never given without its range, and a range that includes zero is called possible luck. */
export function marketPartWords(m: MarketPart): string {
  if (m.status === 'too_few') return `Too early to split: ${m.moves} of ${m.needed} days.`;
  const luck = m.beyond_luck
    ? 'That is more than luck usually explains, though it does not prove skill.'
    : 'That range includes zero, so the rest may be luck.';
  const rough = m.costs_complete ? '' : ' Some costs could not be measured, so these figures are approximate.';
  return `The account's result after costs is ${signed(m.account_pct)}. The market accounts for about ${signed(m.market_part_pct)}. The rest is ${signed(m.rest_pct)}, and could be anywhere from ${signed(m.rest_low_pct)} to ${signed(m.rest_high_pct)}. ${luck}${rough}`;
}

export type TradeRecord = {
  /** Null when it could not be read. Absent from an older gateway. */
  market_part?: MarketPart | null;
  window_days: number;
  close_types: Record<string, number> | null;
  net_equity: NetEquityRow[] | null;
};

export const CLOSE_TYPE_LABELS: Record<string, string> = {
  REBALANCE: 'Routine reshuffle',
  THESIS_FLIP: 'Changed sides',
  VETO_8K: 'Serious company filing',
  VETO_DIVERGENCE: 'Fell out of step with peers',
  STOP_LOSS: 'Loss limit on one position',
  TAKE_PROFIT: 'Profit target',
  HALF_LIFE_DECAY: 'Signal faded',
  MANUAL_KILL: 'Stopped by hand',
  unrecorded: 'Reason not recorded',
};

/** Types with at least one close, most frequent first; null when the record could not be read. Zeros are left out: several types have no rule. */
export function closeTypeRows(counts: Record<string, number> | null | undefined) {
  if (!counts) return null;
  const rows = Object.entries(counts).filter(([, n]) => n > 0);
  const total = rows.reduce((sum, [, n]) => sum + n, 0);
  return rows
    .sort((a, b) => b[1] - a[1])
    .map(([key, count]) => ({ key, label: CLOSE_TYPE_LABELS[key] ?? key, count, share: total ? count / total : 0 }));
}

const money = (v: number) => formatCurrency(v, { compact: false, decimals: 0 });

/** One sentence on the latest day, or nothing when there is no figure to state. */
export function netEquitySentence(rows: NetEquityRow[] | null | undefined): string | null {
  const last = rows && rows.length ? rows[rows.length - 1] : null;
  if (!last || last.equity === null || last.net_equity === null) return null;
  const partial = last.complete ? '' : ' Some costs could not be measured, so treat the second figure as approximate.';
  return `On ${last.day} the practice account showed ${money(last.equity)}. After estimated borrowing, price-impact and fee costs, and dividends it does not record: ${money(last.net_equity)}.${partial}`;
}
