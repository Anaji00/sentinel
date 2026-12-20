import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import { WiderNumbers } from '../components/StockNumbersMore';
import {
  altmanWord,
  beneishWord,
  shortCount,
  streakWord,
  usualWord,
  type Numbers,
} from '../lib/numbers';

const base: Numbers = { ticker: 'KO', available: true };

describe('wider card words', () => {
  it('says the scores and ratios in plain words', () => {
    expect(altmanWord('distress')).toContain('failures cluster');
    expect(altmanWord(null)).toBeNull();
    expect(beneishWord(true)).toContain('warning line');
    expect(usualWord(2.1)).toBe('2.1× its usual');
    expect(usualWord(1.1)).toBe('about usual');
    expect(usualWord(null)).toBeNull();
    expect(streakWord(3)).toBe('3 beats in a row');
    expect(streakWord(-1)).toBe('1 miss in a row');
    expect(streakWord(0)).toBeNull();
    expect(shortCount(1.25e9)).toBe('1.3B');
    expect(shortCount(950)).toBe('950');
  });
});

describe('WiderNumbers', () => {
  it('renders nothing for a card written before the wider card', () => {
    expect(renderToStaticMarkup(<WiderNumbers d={base} />)).toBe('');
  });

  it('shows known figures, leaves out unknown ones and never prints a zero for missing data', () => {
    const d: Numbers = {
      ...base,
      capital_return: { dividend_yield: 2.8, payout_ratio: 76.8, net_buyback_yield: null },
      altman_z: { z: 6.91, zone: 'safe' },
      positioning: {
        short_interest_as_of: '2026-11-30',
        short_pct_shares: 1.4,
        borrow_plenty: true,
        regsho_listed: false,
      },
      earnings_record: {
        quarters: 5,
        beats: 4,
        median_surprise_pct: 1.0,
        last_surprise_pct: 0.3,
        last_period: '2026-09-30',
        streak: 3,
      },
      attention: { news_7d: 7, news_vs_usual: 0.6 },
    };
    const html = renderToStaticMarkup(<WiderNumbers d={d} />);
    expect(html).toContain('Dividend yield');
    expect(html).toContain('2.8%');
    expect(html).toContain('well clear of the distress line');
    expect(html).toContain('Who is short (to 2026-11-30)');
    expect(html).toContain('over 10 million');
    expect(html).toContain('4 of the last 5 quarters');
    expect(html).toContain('3 beats in a row');
    expect(html).toContain('quieter');
    expect(html).not.toContain('Buybacks less new shares');
    expect(html).not.toContain('Reg SHO');
    expect(html).not.toContain('How it runs');
  });

  it('shows a bank its own ratios', () => {
    const html = renderToStaticMarkup(
      <WiderNumbers d={{ ...base, bank: { efficiency_ratio: 60, loans_to_deposits: 75 } }} />,
    );
    expect(html).toContain('own ratios');
    expect(html).toContain('60.0%');
  });
});

describe('head office (17 Dec 2026)', () => {
  it('reads US addresses only', async () => {
    const { hqWords } = await import('../lib/numbers');
    expect(hqWords({ city: 'Santa Clara', state: 'CA' })).toBe('Head office: Santa Clara, CA');
    expect(hqWords({ city: 'London', state: null })).toBeNull();
    expect(hqWords(undefined)).toBeNull();
  });
});
