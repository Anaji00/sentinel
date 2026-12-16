import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';

vi.mock('swr', () => ({
  default: () => ({ data: undefined, error: undefined, mutate: () => {} }),
}));

import { NumbersView } from '../components/StockNumbers';
import {
  crossLine,
  datedLabel,
  debtDate,
  fTally,
  ownPastWord,
  rsiWord,
  scoreTone,
  type Numbers,
} from '../lib/numbers';

const bank: Numbers = {
  ticker: 'JPM',
  available: true,
  sector: 'Financials',
  note: 'Banks have no EV-based figures.',
  valuation: {
    market_cap: 6e11,
    ev: null,
    pe: 12.4,
    ev_ebitda: null,
    ev_sales: null,
    p_fcf: null,
    fcf_yield: null,
    earnings_yield: 8.1,
    shareholder_yield: 4.2,
  },
  against_own_past: { pe: { percentile: 85, median: 11, points: 60 }, ev_ebitda: null },
  growth: { revenue_growth: 6.3, eps_growth: -2.1, fcf_growth: null },
  f_score: { score: 6, of: 8, tests: { positive_return_on_assets: true, no_new_shares: false } },
  price: {
    close: 240,
    day: '2026-12-15',
    vs_sma20: 1.2,
    vs_sma50: 3.4,
    vs_sma200: 12.5,
    trend: 'up',
    last_cross: { day: '2026-06-02', kind: 'golden' },
    ret_1m: 2.5,
    ret_3m: -1.5,
    ret_6m: null,
    ret_12_1: 30.2,
    from_52w_high: -4,
    from_52w_low: 38,
    rsi14: 72,
    atr_pct: 1.6,
    vol_3m: 21,
    beta_1y: 1.05,
    rel_spy_3m: -3,
    volume_vs_50d: 1.1,
  },
  estimates: { report_date: '2027-01-14', eps_estimate: 4.1, change_30d: 1.2, change_90d: null },
  score: { value: 70, growth: 20, quality: null, balance_sheet: 50, momentum: 80 },
  sector_score: { value: 55 },
  sector_medians: { members: 40, pe: 13.1 },
};

describe('numbers helpers', () => {
  it('words scores, own-past position, RSI and the last cross', () => {
    expect([scoreTone(80), scoreTone(50), scoreTone(10), scoreTone(null)]).toEqual([
      'positive',
      'neutral',
      'negative',
      'neutral',
    ]);
    expect(ownPastWord(10)).toBe('cheap for this company');
    expect(ownPastWord(null)).toBeNull();
    expect(rsiWord(72)).toBe('stretched upward');
    expect(crossLine({ day: '2026-06-02', kind: 'death' })).toContain('below');
    expect(crossLine(null)).toBeNull();
  });

  it('dates debt only when it comes from an older balance sheet', () => {
    expect(debtDate({ debt_as_of: '2025-12-31', period_end: '2026-09-30' })).toBe(
      ' (as of 2025-12-31)',
    );
    expect(debtDate({ debt_as_of: '2026-09-30', period_end: '2026-09-30' })).toBe('');
    expect(debtDate({ debt_as_of: null, period_end: '2026-09-30' })).toBe('');
  });

  it('counts only checks with a known answer', () => {
    expect(fTally({ score: 1, of: 2, tests: { a: true, b: false, c: null } })).toEqual({
      passed: 1,
      known: 2,
    });
  });
});

describe('numbers view', () => {
  const html = renderToStaticMarkup(<NumbersView d={bank} />);

  it('shows a dash for every missing figure and never a zero in its place', () => {
    expect(html).toContain('12.4×');
    expect(html).toContain('Value to EBITDA');
    expect(html).not.toMatch(/>0(\.0)?(×|%)</);
    expect(html).not.toContain('under a year of history');
    expect(html).toContain('1.1× its 50-day average');
  });

  it('dates only the debt figures that are known', () => {
    const d = { period_end: '2026-09-30', debt_as_of: '2025-12-31' };
    expect(datedLabel('Debt', 5e9, d)).toBe('Debt (as of 2025-12-31)');
    expect(datedLabel('Net debt', null, d)).toBe('Net debt');
  });

  it('says a multiple has too little history only when the multiple itself is known', () => {
    const young = renderToStaticMarkup(
      <NumbersView
        d={{ ...bank, against_own_past: { pe: { percentile: null, median: null, points: 3 } } }}
      />,
    );
    expect(young.match(/under a year of history/g)).toHaveLength(1);
  });

  it('reads the price action and colours moves by direction', () => {
    expect(html).toContain('Trending up');
    expect(html).toContain('crossed above the 200-day on 2026-06-02');
    expect(html).toContain('stretched upward');
    expect(html).toMatch(/text-negative[^>]*>-1\.5%/);
    expect(html).toMatch(/text-positive[^>]*>\+30\.2%/);
  });

  it('shows the scorecard, health checks and estimate change', () => {
    expect(html).toContain('55 in sector');
    expect(html).toContain('expensive for this company');
    expect(html).toContain('of 2 passed');
    expect(html).toContain('Next report 2027-01-14');
  });
});
