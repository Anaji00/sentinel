import { describe, it, expect } from 'vitest';
import { commonSpan, spanWords, tapeRows } from '../lib/tape';

describe('live tape', () => {
  it('takes the latest price and the change across the readings, in tape order', () => {
    const rows = tapeRows(
      {
        QQQ: [
          { timestamp: 'a', price: 100 },
          { timestamp: 'b', price: 101 },
        ],
        SPY: [
          { timestamp: 'a', price: 200 },
          { timestamp: 'b', price: 198 },
        ],
      },
      ['SPY', 'QQQ', 'VIX'],
    );
    expect(rows.map((r) => r.symbol)).toEqual(['SPY', 'QQQ']);
    expect(rows[0].price).toBe(198);
    expect(rows[0].changePct).toBeCloseTo(-1);
  });

  it('skips bad readings and gives no change from one point', () => {
    const rows = tapeRows(
      {
        GLD: [
          { timestamp: 'a', price: 0 },
          { timestamp: 'b', price: 368.57 },
        ],
      },
      ['GLD'],
    );
    expect(rows).toEqual([{ symbol: 'GLD', price: 368.57, changePct: null, changePoints: null, span: '' }]);
    expect(tapeRows(undefined)).toEqual([]);
  });
});

describe('what the tape\'s moves cover', () => {
  const pts = (from: string, to: string, a: number, b: number) => [
    { timestamp: from, price: a },
    { timestamp: to, price: b },
  ];
  it('moves a yield in points, never as a percent of a percent', () => {
    const [r] = tapeRows({ US02Y: pts('2026-08-31T00:00:00Z', '2026-11-25T00:00:00Z', 4.34, 4.61) }, ['US02Y']);
    expect(r.changePct).toBeNull();
    expect(r.changePoints).toBeCloseTo(0.27);
    expect(r.span).toBe('86 days');
  });
  it('names the span most rows share', () => {
    const rows = tapeRows(
      {
        SPY: pts('2026-11-25T16:00:00Z', '2026-11-25T21:00:00Z', 698, 716),
        QQQ: pts('2026-11-25T16:00:00Z', '2026-11-25T21:00:00Z', 600, 630),
        US02Y: pts('2026-08-31T00:00:00Z', '2026-11-25T00:00:00Z', 4.3, 4.6),
      },
      ['SPY', 'QQQ', 'US02Y'],
    );
    expect(commonSpan(rows)).toBe('5 hours');
  });
  it('words short and unusable spans', () => {
    expect(spanWords('2026-11-25T16:00:00Z', '2026-11-25T16:30:00Z')).toBe('30 minutes');
    expect(spanWords('x', 'y')).toBe('');
  });
});
