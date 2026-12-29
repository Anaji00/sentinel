import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it, vi } from 'vitest';

vi.mock('next/navigation', () => ({
  usePathname: () => '/filings',
  useSearchParams: () => new URLSearchParams(),
  useRouter: () => ({ push: () => undefined }),
}));

import B1Exposure from '../components/B1Exposure';
import ExplainabilityModal from '../components/ExplainabilityModal';
import FilingsStream from '../components/FilingsStream';
import ModelQuota from '../components/ModelQuota';
import { PortfolioLab } from '../components/PortfolioLab';
import { StoryView } from '../components/StockStory';
import Yardstick from '../components/Yardstick';
import { TimeChart } from '../components/places/TimeChart';
import { detailChips, feedLines, safeExternalUrl } from '../lib/digest';

describe('Wave 3 feed detail helpers', () => {
  it('preserves detail on feedLines and extracts clean chips + safe external URLs', () => {
    const lines = feedLines({
      since: '2026-12-27T00:00:00Z',
      as_of: '2026-12-28T00:00:00Z',
      failed: [],
      items: [
        {
          id: 'filing:1',
          kind: 'filing',
          ticker: 'NVDA',
          at: '2026-12-28T14:00:00Z',
          at_precision: 'second',
          title: 'NVDA filed 8-K',
          detail: { form_type: '8-K', url: 'https://www.sec.gov/Archives/edgar/1' },
        },
      ],
    });
    expect(lines[0].detail).toEqual({ form_type: '8-K', url: 'https://www.sec.gov/Archives/edgar/1' });
    expect(detailChips({ form_type: '8-K', horizon: 'monthly', expected_excess_bps: 145.4 })).toEqual([
      'Form 8-K',
      'one-month',
      '+145 bps est.',
    ]);
    expect(detailChips({ level: 150, triggered_price: 152.5 })).toEqual(['Target $150.00 -> $152.50']);
    expect(safeExternalUrl('https://sec.gov/test')).toBe('https://sec.gov/test');
    expect(safeExternalUrl('javascript:alert(1)')).toBeNull();
  });
});

describe('Wave 3 enriched panels', () => {
  it('renders ModelQuota 4-column RPM/TPM/RPD/TPD meters and cooldown pill', () => {
    const html = renderToStaticMarkup(
      <SWRConfig
        value={{
          fallback: {
            '/health/model-quota': {
              count: 1,
              note: null,
              models: [
                {
                  model: 'gemini-2.5-flash',
                  provider: 'gemini',
                  status: 'cooling down',
                  cooling_down_seconds: 180,
                  requests_this_minute: 8,
                  requests_per_minute_limit: 10,
                  requests_today: 400,
                  requests_per_day_limit: 500,
                  tokens_this_minute: 12000,
                  tokens_per_minute_limit: 250000,
                  tokens_today: 180000,
                  tokens_per_day_limit: 1000000,
                  share_of_limit_used: 0.8,
                },
              ],
            },
          },
        }}
      >
        <ModelQuota />
      </SWRConfig>,
    );
    expect(html).toContain('RPM');
    expect(html).toContain('TPM');
    expect(html).toContain('RPD');
    expect(html).toContain('TPD');
    expect(html).toContain('cooldown 3m');
  });

  it('renders Yardstick comparative bars and explicit since date', () => {
    const html = renderToStaticMarkup(
      <SWRConfig
        value={{
          fallback: {
            '/portfolio/yardstick': {
              since: '2026-10-15',
              last_day: '2026-12-26',
              net_size: 0.6,
              replay_beta: 0.55,
              sessions: 45,
              skipped: 0,
              readable_after: 60,
              account: 0.042,
              spy: 0.031,
              matched: 0.019,
              replay_matched: 0.017,
              over_matched: 0.023,
              over_replay_matched: 0.025,
            },
          },
        }}
      >
        <Yardstick />
      </SWRConfig>,
    );
    expect(html).toContain('Since 2026-10-15');
    expect(html).toContain('Comparative return bars anchored at zero');
    expect(html).toContain('Practice account');
  });

  it('renders B1Exposure diverging long/short sector counts', () => {
    const html = renderToStaticMarkup(
      <SWRConfig
        value={{
          fallback: {
            '/portfolio/b1-exposure': {
              rebalanced_on: '2026-12-20',
              scores_as_of: '2026-12-19',
              long: { names: 20, measured: 18, mean_beta: 1.05, median_vol: 0.28 },
              short: { names: 12, measured: 10, mean_beta: 1.2, median_vol: 0.35 },
              net_beta: 0.32,
              top_sectors: {
                long: [['Information Technology', 8], ['Financials', 5]],
                short: [['Information Technology', 3], ['Energy', 4]],
              },
            },
          },
        }}
      >
        <B1Exposure />
      </SWRConfig>,
    );
    expect(html).toContain('Long and short sector counts');
    expect(html).toContain('Information Technology');
    expect(html).toContain('Energy');
  });

  it('renders PortfolioLab 2x2 IC regime matrix visibly with t-stats inline', () => {
    const html = renderToStaticMarkup(
      <SWRConfig
        value={{
          fallback: {
            '/predictions/portfolio-lab': {
              as_of: '2026-12-20',
              ic_by_regime: {
                calm_rising: { dates: 14, mean_ic: 0.068, t: 2.45 },
                stormy_falling: { dates: 6, mean_ic: 0.041, t: 1.12 },
              },
            },
          },
        }}
      >
        <PortfolioLab />
      </SWRConfig>,
    );
    expect(html).toContain('Regime IC matrix');
    expect(html).toContain('t = 2.45');
    expect(html).toContain('t = 1.12');
  });

  it('maps 8-K item codes to plain-English names in FilingsStream', () => {
    const html = renderToStaticMarkup(
      <SWRConfig
        value={{
          fallback: {
            '/filings/latest?limit=50': [
              {
                ticker: 'AAPL',
                company_name: 'Apple Inc.',
                form_type: '8-K',
                filing_date: '2026-12-27',
                is_material_8k: true,
                items: ['2.02', '5.02'],
                summary: 'Quarterly results and board update',
                primary_doc_url: 'https://www.sec.gov/Archives/edgar/aapl',
              },
            ],
          },
        }}
      >
        <FilingsStream />
      </SWRConfig>,
    );
    expect(html).toContain('Results (2.02)');
    expect(html).toContain('Director or officer change (5.02)');
  });

  it('renders actual vs estimated EPS chips in StockStory', () => {
    const html = renderToStaticMarkup(
      <StoryView
        today={new Date('2026-12-28T00:00:00Z')}
        span={30}
        data={{
          ticker: 'NVDA',
          days: 30,
          closes: [
            { day: '2026-12-10', close: 140 },
            { day: '2026-12-20', close: 150 },
          ],
          lanes: [],
          earnings: [{ day: '2026-12-15', eps_actual: 2.15, eps_estimate: 2.0 }],
          unavailable: [],
        }}
      />,
    );
    expect(html).toContain('EPS $2.15 vs $2.00 est.');
    expect(html).toContain('beat (+7.5%)');
  });

  it('renders score_basis and score_coverage_fraction in ExplainabilityModal', () => {
    const html = renderToStaticMarkup(
      <SWRConfig
        value={{
          fallback: {
            '/explain/event/evt-1': {
              event_id: 'evt-1',
              entity: 'NVDA',
              event_type: 'market_anomaly',
              overall_anomaly_score: 0.87,
              is_significant: true,
              score_basis: 'percentile_window',
              score_coverage_fraction: 0.92,
              factor_attribution: [],
              score_adjustments: [],
              provenance: {
                source_collector: 'tradfi',
                event_id: 'evt-1',
                ingest_timestamp: '2026-12-28T12:00:00Z',
                payload_hash: 'abcdef1234567890',
                processing_latency_ms: 12.4,
                data_quality_score: 0.95,
              },
              model_card: {
                model_name: 'rrcf',
                model_family: 'anomaly',
                feature_schema_version: '1.0',
                features_used: ['ret_1d'],
                training_window: '60d',
                model_drift_status: {
                  psi_score: 0.04,
                  drift_state: 'STABLE',
                  last_evaluated: '2026-12-28T00:00:00Z',
                },
              },
              market_microstructure: {},
            },
          },
        }}
      >
        <ExplainabilityModal eventId="evt-1" onClose={() => undefined} />
      </SWRConfig>,
    );
    expect(html).toContain('percentile window');
    expect(html).toContain('92%');
  });

  it('draws a synchronized crosshair line when TimeChart receives activeDay', () => {
    const html = renderToStaticMarkup(
      <TimeChart
        title="Brent oil"
        unit="dollars a barrel"
        from="2026-01-01"
        activeDay="2026-02-01"
        lines={[
          {
            name: 'close',
            main: true,
            points: [
              { day: '2026-01-01', value: 70 },
              { day: '2026-02-01', value: 82 },
              { day: '2026-03-01', value: 78 },
            ],
          },
        ]}
        format={(n) => `$${n.toFixed(0)}`}
      />,
    );
    expect(html).toContain('1 Feb 2026');
    expect(html).toContain('$82');
  });
});
