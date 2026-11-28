import { describe, expect, it } from 'vitest';
import { callDots, chanceSentence, closedTrades, dayDots, swarm, tallySentence, type LedgerTrade } from '../lib/scoreboard';

const t = (idea_day: string, net: number | null, over: Partial<LedgerTrade> = {}): LedgerTrade => ({ idea_day, horizon: 'weekly', ticker: 'AAA', direction: 1, status: 'closed', net_excess: net, ...over });
const trades = [t('2026-11-02', 0.05), t('2026-11-02', -0.01), t('2026-11-03', -0.3, { direction: -1, horizon: 'monthly' }), t('2026-11-03', null), t('2026-11-04', 0.02, { status: 'open' })];
const day = (d: string) => d;

describe('which ideas count', () => {
  it('keeps closed ideas with a result, filtered by horizon and side', () => {
    expect(closedTrades(trades, 'all', 'all')).toHaveLength(3);
    expect(closedTrades(trades, 'monthly', 'all')).toHaveLength(1);
    expect(closedTrades(trades, 'all', 'long')).toHaveLength(2);
    expect(closedTrades(trades, 'all', 'short')).toHaveLength(1);
    expect(closedTrades(undefined, 'all', 'all')).toEqual([]);
  });
  it('turns fractions into percent and merges a day into one dot', () => {
    const c = closedTrades(trades, 'all', 'all');
    expect(callDots(c, day).map((d) => d.value)).toEqual([5, -1, -30]);
    const d = dayDots(c, day);
    expect(d.map((x) => [x.value, x.calls])).toEqual([[2, 2], [-30, 1]]);
  });
});

describe('swarm', () => {
  const dots = callDots(closedTrades(trades, 'all', 'all'), day);
  it('puts gains right of the middle and losses left, clipping the far ones', () => {
    const { placed, tallest } = swarm(dots, 20, 20);
    for (const p of placed) expect(p.value > 0 ? p.x > 0.5 : p.x < 0.5).toBe(true);
    expect(placed.find((p) => p.value === -30)?.clipped).toBe(true);
    expect(tallest).toBe(1);
  });
  it('stacks dots that share a column and counts zero with the losses', () => {
    const same = [0.4, 0.5, 0].map((v, i) => ({ key: `${i}`, value: v, label: '', calls: 1 }));
    const { placed, tallest } = swarm(same, 20, 20);
    expect(tallest).toBe(2);
    expect(placed.find((p) => p.value === 0)!.x).toBeLessThan(0.5);
    expect(swarm([], 20, 20)).toEqual({ placed: [], tallest: 0 });
  });
});

describe('sentences', () => {
  const dots = callDots(closedTrades(trades, 'all', 'all'), day);
  it('counts calls or days', () => {
    expect(tallySentence(dots, false)).toBe('Of 3 closed ideas, 1 beat the S&P 500 after costs (33%).');
    expect(tallySentence(dayDots(closedTrades(trades, 'all', 'all'), day), true)).toBe('Counted by day, 1 of 2 days came out ahead of the S&P 500 after costs.');
    expect(tallySentence([], false)).toContain('No closed ideas');
  });
  it('gives no verdict on too few periods, and nothing without the figures', () => {
    const s = chanceSentence({ n_called: 1413, hit_called: 0.4197, chance_hit: 0.4988, n_independent: 7.6, skill_verdict: 'too few' })!;
    expect(s).toBe('Across all 1,413 graded ideas, the calls were right 42% of the time. Luck with the same mix of buys and bets against would give 50%. They fall in only about 8 separate periods, which is too few to judge.');
    expect(chanceSentence({ n_called: 10, hit_called: 0.4, chance_hit: 0.5, skill_verdict: 'worse than chance' })).toContain('worse than luck');
    expect(chanceSentence({ n_called: 0 })).toBeNull();
    expect(chanceSentence(null)).toBeNull();
  });
});
