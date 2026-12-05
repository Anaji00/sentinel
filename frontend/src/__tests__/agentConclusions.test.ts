import { describe, expect, it } from 'vitest';
import { backfillView, ratesView } from '../lib/agentConclusions';

describe('stored analyst documents', () => {
  it('turns the rates brief into a sentence and short facts', () => {
    const view = ratesView({ regime_summary: 'Curve is normal.', curve_state: 'Normal Steepening', macro_risk_level: 'LOW', tips_yield: 2.95, recommended_hedging: [] });
    expect(view).toEqual({ summary: 'Curve is normal.', facts: ['Curve: normal steepening', 'Risk level: low', '10-year rate after inflation: 2.95%'], hedging: [] });
  });

  it('leaves out an unclassified curve rather than printing it', () => {
    expect(ratesView({ regime_summary: 'x', curve_state: 'Unclassified' })?.facts).toEqual([]);
  });

  it('summarises the price download and keeps its caveats', () => {
    const view = backfillView({ requested_tickers: 186, tickers_with_data: 186, bars_written: 3339325, lookback_days: 60, errors: [], caveats: ['survivorship: current listings only'] });
    expect(view?.line).toBe('Loaded 3,339,325 price bars for 186 of 186 stocks, covering 60 days.');
    expect(view?.caveats).toEqual(['Survivorship: current listings only.']);
  });

  it('gives nothing for an unexpected shape, so the page can fall back', () => {
    expect(ratesView('a sentence')).toBeNull();
    expect(backfillView({ requested_tickers: 3 })).toBeNull();
  });
});
