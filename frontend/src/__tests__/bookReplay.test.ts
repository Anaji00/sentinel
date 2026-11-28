import { describe, expect, it } from 'vitest';
import { biggestSwingIndex, chartShape, daySentence, fillDays, gapPieces, indexAt, standingSentence, widestGapIndex, type NavPoint } from '../lib/bookReplay';

const nav: NavPoint[] = [
  { day: '2026-11-02', nav: 1.0, spy_nav: 1.0 },
  { day: '2026-11-03', nav: 1.01, spy_nav: 1.0 },
  { day: '2026-11-04', nav: 0.98, spy_nav: 1.0 },
  { day: '2026-11-05', nav: 0.97, spy_nav: 0.98 },
];
const day = (iso: string) => iso;
const fills = fillDays(nav, [
  { ticker: 'AAA', action: 'BUY', kind: 'rebalance', fill_day: '2026-11-04' },
  { ticker: 'BBB', action: 'SELL', kind: 'maintenance', fill_day: '2026-11-04' },
  { ticker: 'CCC', action: 'BUY', kind: 'maintenance', fill_day: null },
  { ticker: 'DDD', action: 'BUY', kind: 'maintenance', fill_day: '2026-10-01' },
]);

describe('standing and day sentences', () => {
  it('says where it stands in points, never as a percent of a percent', () => {
    expect(standingSentence(nav)).toBe('The practice portfolio is 1.00 points behind the S&P 500 since it began.');
    expect(standingSentence([])).toBe('The practice portfolio has no results yet.');
    expect(standingSentence([nav[0]])).toContain('level with');
  });
  it('describes a day, naming the widest gap and the orders', () => {
    expect(daySentence(nav, 2, fills, day)).toBe(
      'On 2026-11-04 it was 2.00 points behind the S&P 500. That day it lost 3.00 points against the index. That was its widest gap. 2 orders filled in a rebalance.',
    );
    expect(daySentence(nav, 0, fills, day)).toContain('That was its first day.');
    expect(daySentence(nav, 99, fills, day)).toBe(standingSentence(nav));
  });
});

describe('notable days', () => {
  it('finds the widest gap and the biggest swing', () => {
    expect(widestGapIndex(nav)).toBe(2);
    expect(biggestSwingIndex(nav)).toBe(2);
    expect(widestGapIndex([])).toBeNull();
    expect(biggestSwingIndex([nav[0]])).toBeNull();
  });
  it('keeps only filled orders on days the chart has', () => {
    expect(fills).toHaveLength(1);
    expect(fills[0]).toMatchObject({ index: 2, count: 2, rebalance: true });
    expect(fillDays(nav, null)).toEqual([]);
  });
});

describe('chart shapes', () => {
  const shape = chartShape(nav, 300, 100);
  it('spans the width and puts higher values higher', () => {
    expect(shape.x[0]).toBe(0);
    expect(shape.x[3]).toBe(300);
    expect(shape.book[1]).toBeLessThan(shape.book[2]);
  });
  it('splits a step where the lines cross, so no piece is the wrong colour', () => {
    const pieces = gapPieces(nav, shape, 3);
    expect(pieces.map((p) => p.ahead)).toEqual([true, true, false, false]);
    expect(gapPieces(nav, shape, 0)).toEqual([]);
  });
  it('finds the nearest day from a position', () => {
    expect(indexAt(0, 29)).toBe(0);
    expect(indexAt(1, 29)).toBe(28);
    expect(indexAt(-1, 29)).toBe(0);
    expect(indexAt(0.5, 29)).toBe(14);
    expect(indexAt(0.7, 1)).toBe(0);
  });
});
