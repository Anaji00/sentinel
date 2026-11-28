/**
 * The honest scoreboard on Performance: each closed paper idea as a dot, placed by its result against the S&P 500 after
 * costs (the ledger already signs it by the call's direction, so right of zero means the call paid). Ideas made on the same
 * day tend to succeed or fail together, so the dots can be merged to one per day. The comparison with luck is the
 * backend's own (`/predictions/track-record`), never one made up here.
 */

import { formatNumber } from './format';

export interface LedgerTrade {
  idea_day: string;
  horizon: string;
  ticker: string;
  direction: number;
  status: string;
  /** The result against the S&P 500 after costs, as a fraction: 0.02 is 2%. */
  net_excess: number | null;
}

export interface Dot {
  key: string;
  /** Percent against the S&P 500 after costs. */
  value: number;
  label: string;
  /** How many calls the dot stands for. */
  calls: number;
}

export interface Chance {
  n_called?: number | null;
  n_days?: number | null;
  n_independent?: number | null;
  hit_called?: number | null;
  chance_hit?: number | null;
  skill_verdict?: string | null;
}

export type ScoreSide = 'all' | 'long' | 'short';

export function closedTrades(trades: readonly LedgerTrade[] | undefined, horizon: string, side: ScoreSide): LedgerTrade[] {
  return (trades ?? []).filter(
    (t) =>
      t.status === 'closed' &&
      typeof t.net_excess === 'number' &&
      Number.isFinite(t.net_excess) &&
      (horizon === 'all' || t.horizon === horizon) &&
      (side === 'all' || t.direction === (side === 'long' ? 1 : -1)),
  );
}

export function callDots(trades: readonly LedgerTrade[], day: (iso: string) => string): Dot[] {
  return trades.map((t, i) => ({
    key: `${t.idea_day}|${t.horizon}|${t.ticker}|${i}`,
    value: (t.net_excess as number) * 100,
    label: `${t.ticker}, ${t.direction === -1 ? 'bet against' : 'buy'}, called ${day(t.idea_day)}`,
    calls: 1,
  }));
}

/** One dot per day: the average result of that day's calls. */
export function dayDots(trades: readonly LedgerTrade[], day: (iso: string) => string): Dot[] {
  const by = new Map<string, number[]>();
  for (const t of trades) by.set(t.idea_day, [...(by.get(t.idea_day) ?? []), (t.net_excess as number) * 100]);
  return [...by.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([d, v]) => ({ key: d, value: v.reduce((s, x) => s + x, 0) / v.length, label: `${day(d)}: ${v.length} call${v.length === 1 ? '' : 's'}, on average`, calls: v.length }));
}

export interface Placed extends Dot {
  /** 0 at the left edge, 1 at the right. */
  x: number;
  /** The dot's place in its column, 0 at the bottom. */
  row: number;
  /** True when the result is beyond the axis and the dot sits at its edge. */
  clipped: boolean;
}

/** Stacks dots into `columns` columns across `-limit` to `+limit` percent. A column never mixes gains with losses. */
export function swarm(dots: readonly Dot[], limit: number, columns: number): { placed: Placed[]; tallest: number } {
  const half = Math.max(1, Math.floor(columns / 2));
  const width = limit / half;
  const height = new Map<number, number>();
  const placed = [...dots]
    .sort((a, b) => a.value - b.value)
    .map((d) => {
      const clipped = Math.abs(d.value) > limit;
      const v = Math.max(-limit, Math.min(limit, d.value));
      const step = Math.min(half - 1, Math.floor(Math.abs(v) / width));
      // Exactly zero is not a gain, so it sits with the losses.
      const col = v > 0 ? half + step : half - 1 - step;
      const row = height.get(col) ?? 0;
      height.set(col, row + 1);
      return { ...d, x: (col + 0.5) / (half * 2), row, clipped };
    });
  return { placed, tallest: Math.max(0, ...height.values()) };
}

const pct = (v: number) => `${Math.round(v * 100)}%`;

/** "Of 127 closed ideas, 44 beat the market after costs (35%)." Days instead of calls when merged. */
export function tallySentence(dots: readonly Dot[], byDay: boolean): string {
  if (dots.length === 0) return 'No closed ideas match this choice yet.';
  const won = dots.filter((d) => d.value > 0).length;
  if (byDay) return `Counted by day, ${won} of ${dots.length} day${dots.length === 1 ? '' : 's'} came out ahead of the S&P 500 after costs.`;
  return `Of ${dots.length} closed idea${dots.length === 1 ? '' : 's'}, ${won} beat the S&P 500 after costs (${pct(won / dots.length)}).`;
}

/** The backend's comparison with luck, in words. Null when it has not been worked out. */
export function chanceSentence(c: Chance | null | undefined): string | null {
  if (!c || c.hit_called == null || c.chance_hit == null || !c.n_called) return null;
  const lead = `Across all ${formatNumber(c.n_called, { decimals: 0 })} graded ideas, the calls were right ${pct(c.hit_called)} of the time. Luck with the same mix of buys and bets against would give ${pct(c.chance_hit)}.`;
  const periods = c.n_independent != null ? `They fall in only about ${Math.round(c.n_independent)} separate periods` : 'Too few separate periods are counted';
  if (c.skill_verdict === 'too few') return `${lead} ${periods}, which is too few to judge.`;
  if (c.skill_verdict === 'skill') return `${lead} Counted by separate periods, that is better than luck.`;
  if (c.skill_verdict === 'worse than chance') return `${lead} Counted by separate periods, that is worse than luck.`;
  return `${lead} Counted by separate periods, that cannot be told apart from luck.`;
}
