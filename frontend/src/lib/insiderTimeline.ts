/**
 * Planned insider sales laid out in time: one row per company, one dot per notice on the day it was filed, so several at one
 * company stand out. A notice says someone intends to sell; much of it is routine.
 */

export interface SaleNotice {
  accession: string;
  ticker: string | null;
  issuer_name: string | null;
  seller: string | null;
  market_value: number | null;
  notice_date: string | null;
}

export interface SaleDot {
  key: string;
  /** 0 at the first day shown, 1 at the last. */
  x: number;
  /** Radius in pixels, from the value of the planned sale. */
  r: number;
  day: string;
  seller: string;
  value: number | null;
}

export interface SaleRow {
  ticker: string;
  name: string;
  total: number;
  sellers: number;
  dots: SaleDot[];
}

export interface SaleTimeline {
  rows: SaleRow[];
  from: string;
  to: string;
}

const dayOf = (s: string | null | undefined) => (s && /^\d{4}-\d{2}-\d{2}/.test(s) ? s.slice(0, 10) : null);
const ms = (d: string) => Date.parse(`${d}T00:00:00Z`);

/** Companies with the most separate sellers first, then the largest planned value. Notices with no ticker or date are left out. */
export function saleTimeline(notices: readonly SaleNotice[] | null | undefined, limit = 10): SaleTimeline | null {
  const dated = (notices ?? []).flatMap((n) => {
    const day = dayOf(n.notice_date);
    return n.ticker && day ? [{ n, day }] : [];
  });
  if (dated.length === 0) return null;
  const days = dated.map((d) => d.day).sort();
  const [from, to] = [days[0], days[days.length - 1]];
  const span = ms(to) - ms(from);
  const largest = Math.max(1, ...dated.map((d) => d.n.market_value ?? 0));
  const by = new Map<string, typeof dated>();
  for (const d of dated) by.set(d.n.ticker as string, [...(by.get(d.n.ticker as string) ?? []), d]);
  const rows: SaleRow[] = [...by.entries()].map(([ticker, list]) => ({
    ticker,
    name: list[0].n.issuer_name ?? ticker,
    total: list.reduce((a, d) => a + (d.n.market_value ?? 0), 0),
    sellers: new Set(list.map((d) => d.n.seller ?? d.n.accession)).size,
    dots: list.map((d) => ({
      key: d.n.accession,
      x: span > 0 ? (ms(d.day) - ms(from)) / span : 0.5,
      // Area follows value, between 4 and 12 pixels; an unknown value is drawn smallest.
      r: 4 + 8 * Math.sqrt(Math.max(0, d.n.market_value ?? 0) / largest),
      day: d.day,
      seller: d.n.seller ?? 'Unnamed',
      value: d.n.market_value,
    })),
  }));
  return { rows: rows.sort((a, b) => b.sellers - a.sellers || b.total - a.total).slice(0, limit), from, to };
}

/** Rows that arrived since the reader last looked: those whose key is not among the ones already shown. */
export function splitArrivals<T>(rows: readonly T[], seen: ReadonlySet<string> | null, key: (row: T) => string): { shown: T[]; waiting: number } {
  if (!seen) return { shown: [...rows], waiting: 0 };
  const shown = rows.filter((r) => seen.has(key(r)));
  // If nothing already shown is still in the list, holding the new ones back would leave an empty page.
  if (shown.length === 0) return { shown: [...rows], waiting: 0 };
  return { shown, waiting: rows.length - shown.length };
}
