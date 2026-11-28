import { describe, expect, it } from 'vitest';
import type { Bar } from '../lib/candles';
import { chartWindow, eventTally, windowSentence } from '../lib/chartWindow';
import type { PlacedEvent } from '../lib/events';

const bar = (day: string, close: number): Bar => ({ ts: `${day}T00:00:00+00:00`, open: close, high: close, low: close, close, volume: 1 });
const bars = [bar('2026-11-02', 100), bar('2026-11-03', 96), bar('2026-11-04', 92), bar('2026-11-05', 95)];
const ev = (i: number, kind: PlacedEvent['kind'], count = 1): PlacedEvent => ({ i, kind, count, date: '2026-11-03', label: 'x' });
const placed = [ev(0, 'filing'), ev(1, 'filing'), ev(2, 'alert', 3), ev(3, 'earnings')];
const spy = [bar('2026-11-02', 500), bar('2026-11-03', 498), bar('2026-11-04', 495), bar('2026-11-05', 500)];

describe('chartWindow', () => {
  it('measures the stock and the market over the same bars, in either drag direction', () => {
    const w = chartWindow(bars, placed, 2, 0, '1d', spy)!;
    expect(w).toMatchObject({ from: 0, to: 2 });
    expect(w.movePct).toBeCloseTo(-8);
    expect(w.marketPct).toBeCloseTo(-1);
    expect(w.events.map((e) => e.kind)).toEqual(['filing', 'filing', 'alert']);
  });
  it('needs two bars and clamps to the chart', () => {
    expect(chartWindow(bars, placed, 1, 1, '1d', spy)).toBeNull();
    expect(chartWindow([], placed, 0, 3, '1d')).toBeNull();
    expect(chartWindow(bars, placed, -5, 99, '1d')).toMatchObject({ from: 0, to: 3 });
  });
  it('leaves the market out when its bars do not cover the stretch', () => {
    expect(chartWindow(bars, placed, 0, 2, '1d', spy.slice(1))?.marketPct).toBeNull();
    expect(chartWindow(bars, placed, 0, 2, '1d', null)?.marketPct).toBeNull();
  });
});

describe('words', () => {
  it('counts every event behind a marker', () => {
    expect(eventTally(placed)).toBe('1 earnings date, 2 filings and 3 alerts');
    expect(eventTally([ev(0, 'alert')])).toBe('1 alert');
    expect(eventTally([])).toBe('');
  });
  it('says what happened and never what caused it', () => {
    const s = windowSentence(chartWindow(bars, placed, 0, 2, '1d', spy)!, 'XYZ', 'Nov 2', 'Nov 4');
    expect(s).toBe('From Nov 2 to Nov 4, XYZ was down 8.0%. The S&P 500 was down 1.0% over the same stretch. Recorded in this period: 2 filings and 3 alerts.');
    expect(s).not.toMatch(/because|caused|due to/i);
    expect(windowSentence(chartWindow(bars, [], 0, 2, '1d', null)!, 'XYZ', 'a', 'b')).toContain('does not mean nothing happened');
  });
});
