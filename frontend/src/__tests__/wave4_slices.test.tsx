import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it, vi } from 'vitest';

vi.mock('next/link', () => ({
  default: ({ href, children, ...rest }: { href: string; children: React.ReactNode }) => (
    <a href={href} {...rest}>
      {children}
    </a>
  ),
}));

vi.mock('next/navigation', () => ({
  usePathname: () => '/stock/NVDA',
  useSearchParams: () => new URLSearchParams(),
  useRouter: () => ({ push: () => undefined }),
}));

import { EntityRosettaView, type EntityGraphResponse } from '../components/EntityRosettaCard';
import { ShortSqueezeView, type SqueezeResponse } from '../components/ShortSqueezeCockpit';
import ScenarioProvenance, { type ScenarioProvenanceResponse } from '../components/ScenarioProvenance';
import ExplainabilityModal from '../components/ExplainabilityModal';
import { StockIntelHeader } from '../components/StockIntelHeader';

describe('Wave 4 frontend slices', () => {
  it('renders EntityRosettaView with canonical IDs, maritime Helped badge, and linked vessel', () => {
    const payload: EntityGraphResponse = {
      ticker: 'STNG',
      entities: [
        {
          canonical_id: 'ent-stng',
          name: 'Scorpio Tankers Inc.',
          entity_type: 'company',
          cik: '0001483934',
          lei: '549300SCORPIOLEI0001',
          imo: '9701234',
          icao24: null,
          uei: null,
          duns: null,
          ticker: 'STNG',
          parent_ticker: 'STNG',
          sanctioned: false,
          sanction_programs: [],
          source: 'sec_gleif',
          updated_at: '2026-12-28T00:00:00Z',
        },
      ],
      subsidiaries: [
        {
          name: 'STI Fleet Holdings',
          jurisdiction: 'MH',
          relationship: 'SUBSIDIARY_OF',
          lei: null,
          source: 'sec_exhibit_21',
          confidence: 0.95,
        },
      ],
      vessels: [
        {
          ship_key: 'imo:9701234',
          imo: '9701234',
          mmsi: '538005555',
          name: 'STI BERING',
          vessel_type: 'Product Tanker',
          flag: 'MH',
          length_m: 183,
          dwt: 50000,
          destination: 'SINGAPORE',
          last_seen: '2026-12-28T00:00:00Z',
          last_speed: 13.4,
          last_source: 'ais',
        },
      ],
      aircraft: [],
      contracts: [],
      grants: [],
      place_exposures: [
        {
          place: 'hormuz',
          place_name: 'Strait of Hormuz',
          side: 'helped',
          reason: 'Longer voyages kept daily rates above the year before.',
          source: 'https://seatrade-maritime.com/tankers/scorpio-tankers-profits-soar-on-market-disruption',
          checked: '2026-12-26',
        },
      ],
      sanctioned: false,
      sanction_programs: [],
      unavailable: [],
    };

    const html = renderToStaticMarkup(<EntityRosettaView data={payload} />);
    expect(html).toContain('Follow the entity');
    expect(html).toContain('0001483934');
    expect(html).toContain('Strait of Hormuz');
    expect(html).toContain('Helped by disruption');
    expect(html).toContain('Linked vessels (1)');
  });

  it('renders ShortSqueezeView with Reg SHO badge, FTD table, borrow fee, and FINRA short volume', () => {
    const payload: SqueezeResponse = {
      ticker: 'GME',
      cusips: ['36467W109'],
      reg_sho: {
        on_list_recent: true,
        days_in_window: 5,
        latest_date: '2026-12-28',
        exchange: 'NYSE',
        security_name: 'GameStop',
      },
      latest_ftd: {
        settle_day: '2026-12-18',
        cusip: '36467W109',
        quantity: 450000,
        price: 24.5,
        notional_usd: 11025000,
      },
      max_ftd_quantity: 450000,
      ftds: [
        { settle_day: '2026-12-18', cusip: '36467W109', quantity: 450000, price: 24.5, notional_usd: 11025000 },
      ],
      latest_borrow: { day: '2026-12-28', fee_rate: 18.25, rebate_rate: -13.0, available: 25000 },
      borrow_history: [
        { day: '2026-12-28', fee_rate: 18.25, rebate_rate: -13.0, available: 25000 },
        { day: '2026-12-27', fee_rate: 14.0, rebate_rate: -9.0, available: 40000 },
      ],
      latest_short_volume: {
        day: '2026-12-28',
        short_volume: 620000,
        exempt_volume: 40000,
        total_volume: 1000000,
        short_ratio: 0.62,
        exempt_ratio: 0.04,
      },
      short_volume_history: [],
      retail_attention: [
        { day: '2026-12-28', source: 'apewisdom', mentions: 840, rank: 2, upvotes: 4100, sentiment: null, bullish_pct: null },
      ],
      unavailable: [],
    };

    const html = renderToStaticMarkup(<ShortSqueezeView data={payload} />);
    expect(html).toContain('Short-squeeze and settlement stress');
    expect(html).toContain('Reg SHO threshold (5d · NYSE)');
    expect(html).toContain('18.25%');
    expect(html).toContain('62.0%');
    expect(html).toContain('36467W109');
    expect(html).toContain('840 mentions');
  });

  it('renders ScenarioProvenance with base-rate move_chance and sentence provenance', () => {
    const prov: ScenarioProvenanceResponse = {
      scenario_id: 'scen-1',
      unavailable: [],
      claims: [
        {
          n: 1,
          hypothesis: 1,
          polarity: 'confirm',
          ticker: 'FRO',
          text: 'FRO rises 8% in 10 sessions',
          status: 'open',
          observed: null,
          move_chance: 0.28,
          move_chance_plain: 0.22,
          sessions: 10,
          base_day: '2026-12-28',
          decided_on: null,
        },
      ],
      trail: {
        sentences: [
          { text: 'Tanker transit fell 35%.', kind: 'traced', refs: ['E1'] },
          { text: 'Margins may expand.', kind: 'projected', refs: [] },
        ],
        items: { E1: 'PortWatch Hormuz daily transit count' },
      },
    };

    const html = renderToStaticMarkup(
      <SWRConfig value={{ fallback: { '/scenarios/scen-1/provenance': prov }, provider: () => new Map() }}>
        <ScenarioProvenance scenarioId="scen-1" />
      </SWRConfig>,
    );

    expect(html).toContain('FRO rises 8% in 10 sessions');
    expect(html).toContain('28% of the time');
    expect(html).toContain('Tanker transit fell 35%.');
    expect(html).toContain('Margins may expand.');
    expect(html).toContain('E1');
  });

  it('renders calibrated_p_big_move and score_health in ExplainabilityModal', () => {
    const explainPayload = {
      event_id: 'evt-1',
      entity: 'NVDA',
      event_type: 'headline',
      overall_anomaly_score: 0.72,
      is_significant: true,
      factor_attribution: [],
      score_adjustments: [],
      score_basis: 'percentile',
      score_coverage_fraction: 0.92,
      calibrated_p_big_move: 0.345,
      score_health: {
        status: 'known_issue' as const,
        events: 500,
        problems: ['only 1 distinct values over 500 events'],
        known: 'fixed at 0.5',
      },
      provenance: {
        source_collector: 'alpaca_news',
        event_id: 'evt-1',
        ingest_timestamp: '2026-12-28T10:00:00Z',
        payload_hash: 'sha256:abcdef1234567890',
        processing_latency_ms: 4.2,
        data_quality_score: null,
      },
      model_card: {
        model_name: 'RRCF-StreamingAnomaly-v1',
        model_family: 'RRCF',
        feature_schema_version: 'v2.6',
        features_used: ['price_return_zscore'],
        training_window: 'Online',
        model_drift_status: {
          psi_score: 0.04,
          drift_state: 'STABLE' as const,
          last_evaluated: '2026-12-28T00:00:00Z',
        },
      },
      market_microstructure: {},
    };

    const html = renderToStaticMarkup(
      <SWRConfig value={{ fallback: { '/explain/event/evt-1': explainPayload }, provider: () => new Map() }}>
        <ExplainabilityModal eventId="evt-1" onClose={() => {}} />
      </SWRConfig>,
    );

    expect(html).toContain('Calibrated P(big move)');
    expect(html).toContain('34.5%');
    expect(html).toContain('Known score cap');
  });

  it('renders enriched StockIntelHeader metrics and X/60d lean progress', () => {
    const fallback = {
      '/intel/stock-signals/NVDA': {
        ticker: 'NVDA',
        conviction: {
          conviction_score: 40,
          direction: 'bullish',
          veto_gates: ['short_veto_squeeze'],
        },
        trend_regime: {
          regime: 'uptrend_steady',
          ret_5d_pct: 4.2,
          realized_vol_20d_pct: 38.5,
        },
        expected_move_band: {
          horizon_days: 5,
          base_symmetric_move_pct: 4.0,
          expected_upside_pct: 5.5,
          expected_downside_pct: -3.2,
          skew_asymmetry_ratio: 1.72,
          drivers: ['upside_call_chase'],
        },
        smart_money_divergence: {
          smart_money_regime: 'insider_vs_shorts_battleground',
          battleground_intensity: 78,
          summary: 'Insiders accumulated while short volume climbed.',
        },
        options_skew: { regime: 'upside_call_chase' },
        data_health: {
          as_of: {
            options_surface: '2026-12-30',
            short_interest: null,
            insider_transactions: '2026-09-28',
            osint_feeds: new Date(Date.now() - 2 * 3600_000 - 5000).toISOString(),
          },
        },
      },
      '/intel/stock-lean/record': {
        status: 'collecting',
        days: 12,
        days_needed: 60,
        sessions_held: 5,
        days_stored: 18,
        stocks: 250,
      },
    };

    const html = renderToStaticMarkup(
      <SWRConfig value={{ fallback, provider: () => new Map() }}>
        <StockIntelHeader ticker="NVDA" />
      </SWRConfig>,
    );

    expect(html).toContain('5d: +4.2%');
    expect(html).toContain('20d vol: 38.5%');
    expect(html).toContain('Skew 1.72x');
    expect(html).toContain('18/60d');
    expect(html).toContain('Tug 78');
    expect(html).toContain('Veto: High short-squeeze risk');
    expect(html).toContain('options prices from 2026-12-30; short interest settled unknown; latest insider trade on file 2026-09-28');
    expect(html).toContain('feeds read 2h ago.');
  });
});
