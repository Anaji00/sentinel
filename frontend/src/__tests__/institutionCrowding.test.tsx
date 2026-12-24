import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { InstitutionCrowding } from '../components/StockIntelHeader';

const base = {
  regime: 'normal' as const, days_to_exit: 6.2, exit_percentile: 0.4, filer_count: 900, holder_change_pct: 1.1, top5_share_pct: 31, hhi: 400,
  top_holders: [{ name: 'Fund One', share_pct: 9.1 }], period: '2026-09-30', public_day: '2026-11-19',
};

describe('InstitutionCrowding', () => {
  it('shows the days and the holders without a warning when the stock is not crowded', () => {
    const html = renderToStaticMarkup(<InstitutionCrowding c={base} />);
    expect(html).toContain('6.2 days');
    expect(html).toContain('Fund One (9.1%)');
    expect(html).not.toContain('Crowded');
  });

  it('warns about a fall, says it is untested and gives no direction', () => {
    const html = renderToStaticMarkup(<InstitutionCrowding c={{ ...base, regime: 'crowded_exit_risk', days_to_exit: 48, exit_percentile: 0.95 }} />);
    expect(html).toContain('Crowded');
    expect(html).toContain('has not been tested');
    expect(html).toContain('not say which way');
  });

  it('shows nothing until 13F data is loaded', () => {
    expect(renderToStaticMarkup(<InstitutionCrowding c={{ ...base, regime: 'unknown', days_to_exit: null, top_holders: [] }} />)).toBe('');
  });
});
