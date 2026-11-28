import { describe, expect, it } from 'vitest';
import { breakSentence, rebase } from '../lib/peers';
import type { StripRow } from '../lib/strip';
import { orderTiles, standout, tilesSentence } from '../lib/watchTiles';

const row = (ticker: string, change_pct: number | null, regime: string | null = null) =>
  ({ ticker, change_pct, regime: regime ? { label: regime, action: null, alert_at: null } : null }) as unknown as StripRow;

describe('watch tiles', () => {
  it('stands out for a described move or a large one, and says why', () => {
    expect(standout(row('A', 0.5, 'UNEXPLAINED_DISLOCATION'))).toBe('Unexplained move.');
    expect(standout(row('B', -4.2))).toBe('Down 4.2%, a large move.');
    expect(standout(row('C', 2.9))).toBeNull();
    expect(standout(row('D', null))).toBeNull();
  });
  it('puts standouts first and keeps the rest in order', () => {
    const t = orderTiles([row('A', 1), row('B', 5), row('C', 0), row('D', -3)]);
    expect(t.map((x) => x.ticker)).toEqual(['B', 'D', 'A', 'C']);
    expect(tilesSentence(t)).toBe('2 of your stocks stand out.');
    expect(tilesSentence(orderTiles([row('A', 1)]))).toBe('Nothing unusual among your stocks.');
  });
});

const bars = (...closes: [string, number][]) => closes.map(([ts, close]) => ({ ts, close }));

describe('peer chart', () => {
  const chart = rebase([
    { ticker: 'ME', bars: bars(['2026-11-02', 100], ['2026-11-03', 90], ['2026-11-04', 80]) },
    { ticker: 'P1', bars: bars(['2026-11-02', 50], ['2026-11-04', 51]) },
    { ticker: 'P2', bars: bars(['2026-11-02', 10], ['2026-11-03', 10], ['2026-11-04', 10.4]) },
    { ticker: 'LATE', bars: bars(['2026-11-03', 5], ['2026-11-04', 6]) },
  ])!;
  it('starts every line at zero by date, leaving gaps and dropping lines without the first day', () => {
    expect(chart.lines.map((l) => l.ticker)).toEqual(['ME', 'P1', 'P2']);
    expect(chart.lines[0].values[0]).toBe(0);
    expect(chart.lines[0].values[2]).toBeCloseTo(-20);
    expect(chart.lines[1].values[1]).toBeNull();
  });
  it('compares with the middle peer', () => {
    expect(breakSentence(chart)).toBe('Since the first day shown, ME is down 20.0% and the middle of its 2 closest peers is up 3.0%, a gap of 23.0 points.');
    expect(breakSentence({ days: chart.days, lines: [chart.lines[0]] })).toBeNull();
    expect(rebase([{ ticker: 'X', bars: bars(['2026-11-02', 1]) }])).toBeNull();
  });
});
