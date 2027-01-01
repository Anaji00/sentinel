import { describe, expect, it } from 'vitest';
import { callsHeadline, intelHeadline, marketHeadline } from '../lib/headlines';

const NOW = new Date('2026-11-26T15:00:00Z');

describe('calls headline', () => {
  it('counts only strong evidence and says which way most of it points', () => {
    const h = callsHeadline([
      { net: -7, confidence: 'higher' },
      { net: -3, confidence: 'higher' },
      { net: 4, confidence: 'higher' },
      { net: 5, confidence: 'moderate' },
      { net: 0, confidence: 'higher' },
    ], '2026-11-25', NOW);
    expect(h).toMatchObject({ value: '3', tone: 'negative' });
    expect(h?.detail).toBe('1 point up, 2 point down. Tap one to see why. Model data to 2026-11-25.');
  });

  it('says so when nothing is strong, and nothing while loading', () => {
    expect(callsHeadline([], '2026-11-25', NOW)?.value).toBe('0');
    expect(callsHeadline([{ net: 2, confidence: 'low' }], '2026-11-25', NOW)?.tone).toBe('neutral');
    expect(callsHeadline(undefined, '2026-11-25', NOW)).toBeNull();
  });

  it('uses the singular for one stock', () => {
    expect(callsHeadline([{ net: 2, confidence: 'higher' }], '2026-11-25', NOW)?.label).toBe('stock with strong evidence');
  });

  it('never says today, and says when the model data is old or missing', () => {
    const board = [{ net: 2, confidence: 'higher' }];
    const old = callsHeadline(board, '2026-11-20', NOW);
    expect(`${old?.label} ${old?.detail}`).not.toMatch(/today/i);
    expect(old?.detail).toContain('Model data to 2026-11-20, which is out of date.');
    expect(callsHeadline(board, null, NOW)?.detail).toContain('The model date is not available.');
  });
});

describe('markets headline', () => {
  it('shows the signed S&P 500 move with its mood', () => {
    expect(marketHeadline({ spy_change_pct: 0.876, regime: 'stressed' }, 'open')).toEqual({
      value: '+0.88%', label: 'S&P 500 today', detail: 'A stressed market.', tone: 'positive',
    });
    expect(marketHeadline({ spy_change_pct: -1.2, regime: 'calm' }, 'open')?.value).toBe('−1.20%');
  });

  it('says "since the last close" whenever the market is not open, never "today"', () => {
    for (const state of ['pre', 'after', 'closed'] as const) expect(marketHeadline({ spy_change_pct: 0.65, regime: 'stressed' }, state)?.label).toBe('S&P 500 since the last close');
  });

  it('trusts the session the server names over the browser clock', () => {
    expect(marketHeadline({ spy_change_pct: 1.11, spy_session: 'after_hours' }, 'open')?.label).toBe('S&P 500 since the last close');
    expect(marketHeadline({ spy_change_pct: 1.11, spy_session: 'closed' }, 'open')?.label).toBe('S&P 500 since the last close');
    expect(marketHeadline({ spy_change_pct: 0.4, spy_session: 'regular' }, 'closed')?.label).toBe('S&P 500 today');
  });

  it('is absent without a figure rather than showing zero', () => {
    expect(marketHeadline({ regime: 'calm' }, 'open')).toBeNull();
    expect(marketHeadline(null, 'open')).toBeNull();
    expect(marketHeadline({ spy_change_pct: 0.2 }, 'open')?.detail).toBe('Market mood not measured.');
  });
});

describe('intel headline', () => {
  it('counts zones and dark ships', () => {
    const h = intelHeadline(13, 2983, 468);
    expect(h?.value).toBe('13');
    // Reworded 26 Dec 2026: a silent ship may only be out of range, so the page no longer says it switched its transponder off.
    expect(h?.detail).toBe('468 of 2,983 tracked ships have stopped reporting their position.');
    expect(h?.tone).toBe('negative');
  });

  it('names the waters no ship is heard from, so a low count does not read as calm', () => {
    const unheard = ['Taiwan Strait', 'Bab-el-Mandeb', 'Suez Canal'].map((area) => ({ area, last_heard_at: null }));
    expect(intelHeadline(2, 900, 12, unheard)?.detail).toBe(
      '12 of 900 tracked ships have stopped reporting their position. The live feed hears no ship in Taiwan Strait, Bab-el-Mandeb or Suez Canal, so none can be seen going silent there.',
    );
    expect(intelHeadline(2, 900, 12, unheard.slice(0, 1))?.detail).toContain('hears no ship in Taiwan Strait, so');
    for (const all of [[], null, undefined]) expect(intelHeadline(2, 900, 12, all)?.detail).toMatch(/position\.$/);
  });

  it('says ship tracking is silent instead of showing zero dark ships', () => {
    expect(intelHeadline(2, undefined, undefined)?.detail).toBe('Ship tracking is not reporting right now.');
    expect(intelHeadline(1, 0, 0)?.detail).toBe('Ship tracking is not reporting right now.');
    expect(intelHeadline(0, 100, 5)?.tone).toBe('neutral');
    expect(intelHeadline(undefined, 100, 5)).toBeNull();
  });
});
