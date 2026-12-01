/** The paper trader's record: how positions were closed, and its value after the costs the paper account leaves out. */
import { formatCurrency } from './format';

export type NetEquityRow = { day: string; equity: number | null; net_equity: number | null; complete: boolean; unmeasured: string[] | null };

export type TradeRecord = {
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
