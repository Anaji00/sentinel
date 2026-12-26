import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { categoryLabel, parseWatchlistTickers, RIPPLE_PRESETS } from '../lib/intelHub';

vi.mock('swr', () => ({
  default: () => ({ data: undefined, error: undefined, mutate: vi.fn() }),
  useSWRConfig: () => ({ mutate: vi.fn() }),
}));

import IntelHub from '../components/IntelHub';

describe('IntelHub helpers and render', () => {
  it('parses and deduplicates watchlist tickers cleanly', () => {
    expect(parseWatchlistTickers('nvda, xom; TSM nvda  aapl')).toEqual(['NVDA', 'XOM', 'TSM', 'AAPL']);
  });

  it('formats category labels and provides ripple presets', () => {
    expect(categoryLabel('federal_register')).toBe('Federal Register');
    expect(categoryLabel('sec_enforcement')).toBe('SEC Enforcement');
    expect(RIPPLE_PRESETS.length).toBeGreaterThanOrEqual(5);
  });

  it('renders all 7 Desk Hub tabs without crashing', () => {
    const html = renderToStaticMarkup(<IntelHub />);
    for (const label of [
      'Morning Brief',
      'My shared risks',
      'What-If Ripple',
      'Ticker Timeline',
      'Energy &amp; Freight',
      'Catalyst Calendar',
      'Receipts &amp; Track Record',
    ]) {
      expect(html).toContain(label);
    }
  });
});
