import { describe, expect, it } from 'vitest';
import { saleTimeline, splitArrivals, type SaleNotice } from '../lib/insiderTimeline';

const n = (accession: string, ticker: string | null, seller: string, market_value: number | null, notice_date: string | null): SaleNotice => ({ accession, ticker, issuer_name: null, seller, market_value, notice_date });

describe('saleTimeline', () => {
  const t = saleTimeline([n('1', 'AAA', 'x', 100, '2026-11-01'), n('2', 'AAA', 'y', 400, '2026-11-11'), n('3', 'BBB', 'z', 10_000, '2026-11-06'), n('4', null, 'q', 5, '2026-11-02'), n('5', 'CCC', 'q', 5, null)])!;
  it('puts companies with more sellers first and places dots in time', () => {
    expect(t.rows.map((r) => r.ticker)).toEqual(['AAA', 'BBB']);
    expect(t.rows[0].dots.map((d) => d.x)).toEqual([0, 1]);
    expect(t.rows[1].dots[0].x).toBeCloseTo(0.5);
    expect([t.from, t.to]).toEqual(['2026-11-01', '2026-11-11']);
  });
  it('sizes by value and keeps an unknown value smallest', () => {
    expect(t.rows[1].dots[0].r).toBe(12);
    expect(t.rows[0].dots[1].r).toBeGreaterThan(t.rows[0].dots[0].r);
    expect(saleTimeline([n('1', 'AAA', 'x', null, '2026-11-01')])!.rows[0].dots[0].r).toBe(4);
  });
  it('is null with nothing to place', () => {
    expect(saleTimeline([])).toBeNull();
    expect(saleTimeline(null)).toBeNull();
  });
});

describe('splitArrivals', () => {
  const key = (s: string) => s;
  it('holds new rows back until asked', () => {
    expect(splitArrivals(['c', 'b', 'a'], new Set(['a', 'b']), key)).toEqual({ shown: ['b', 'a'], waiting: 1 });
  });
  it('shows everything the first time, and when nothing old is left', () => {
    expect(splitArrivals(['a'], null, key)).toEqual({ shown: ['a'], waiting: 0 });
    expect(splitArrivals(['z'], new Set(['a']), key)).toEqual({ shown: ['z'], waiting: 0 });
  });
});
