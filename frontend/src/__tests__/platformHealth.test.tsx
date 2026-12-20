import { retiredSources } from '../lib/platformHealth';
import React from 'react';
import { renderToString } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it } from 'vitest';
import GeoRiskLine from '../components/GeoRiskLine';
import PlatformHealth from '../components/PlatformHealth';
import { ago, alertMoveLine, memoryLine, sourceSummary, troubled, type SourceReport } from '../lib/platformHealth';

const sources: SourceReport = {
  generated_at: '2026-12-04T03:20:27+00:00',
  counts: { ok: 77, silent: 1, retired: 5, refused: 1 },
  sources: [
    { source: 'un_news', type: 'headline', status: 'silent', why: 'nothing for 111.3 h' },
    { source: 'bbc', type: 'headline', status: 'ok' },
    { source: 'cboe_chains', status: 'refused', reason: 'the source answered 403' },
    { source: 'ransomware', type: 'cyber', status: 'retired', why: 'collectors retired' },
  ],
};

describe('platform health wording', () => {
  it('lists only sources needing a look, refused first', () => {
    expect(troubled(sources).map((s) => s.source)).toEqual(['cboe_chains', 'un_news']);
    expect(sourceSummary(sources)).toBe('77 ok, 1 refused, 1 silent, 5 retired');
    expect(sourceSummary({ generated_at: null, counts: {}, sources: [] })).toContain('not written a report');
  });

  it('says plainly when a check has not passed or memory is unlimited', () => {
    expect(alertMoveLine({ generated_at: null, alerts: 3, weeks: 0, validated: false, mean_ic: null, baseline_ic: null, t: null, reason: 'too few alerts' }))
      .toBe('Has not passed its check, so nothing uses its predictions. Too few alerts.');
    expect(memoryLine({ used_mb: 10, max_mb: null, used_share: null, evicted_since_baseline: null, alarms: [] }))
      .toBe('10 MB used, no limit set; dropped keys not yet counted.');
    expect(ago(null)).toBe('never');
    expect(ago(7200)).toBe('2 h ago');
  });
});

describe('platform health panel', () => {
  it('draws each block from its own feed', () => {
    const html = renderToString(
      <SWRConfig
        value={{
          fallback: {
            '/health/source-report': sources,
            '/health/mechanisms': { declared: 1, never_fired: 1, mechanisms: [{ mechanism: 'x.y', describes: 'a bar that refuses', times: 0, silent_seconds: null, never: true }] },
            '/health/model-checks': {
              alert_move: null,
              extraction: { generated_at: '2026-11-30', auditor: 'gemini', checks: [{ key: 'guidance', label: 'Company guidance', n: 19, agree: 0.526, kappa: 0.269 }] },
              geopolitical: { as_of: '2026-12-01', ma7: 141.7, year_mean: 177.7, z: -0.6, elevated: false },
              unreadable: ['alert_move'],
            },
            '/health/redis': { used_mb: 300, max_mb: 400, used_share: 0.75, evicted_since_baseline: 0, alarms: [] },
            '/health/correlation-funnel': { days: 7, total: 10, graded_noise: { families: 1, correlations: 10, share: 1, tagged: 3 },
              families: [{ family: 'rule_event', correlations: 10, share: 1, tier1: 10, tier2: 0, tier3: 0, rules: 4, graded_noise: true, noise_tagged: 3 }] },
            '/health/latency?limit=10': { slow_ms: 1000, window: 500, routes: [{ route: '/api/v1/alt-data', requests: 4, p50_ms: 20, p95_ms: 1500, slow: 1, errors: 0 }] },
          },
        }}
      >
        <PlatformHealth />
        <GeoRiskLine />
      </SWRConfig>,
    ).replace(/<!-- -->/g, '');
    for (const text of ['cboe_chains', 'the source answered 403', 'a bar that refuses', 'never run', 'Company guidance', '53% of 19 samples',
      'Stored but unreadable: alert move', '300 of 400 MB', 'rule event', 'graded noise', '10 of 10 (100.0%) came from 1 family graded as not preceding bigger moves', '/api/v1/alt-data', '95% within 1.5 s', 'below its one-year average of 178']) {
      expect(html).toContain(text);
    }
    // 4 Dec: retired sources are shown with their reason, folded away from the ones that need a look.
    expect(html.indexOf('collectors retired')).toBeGreaterThan(html.indexOf('Switched off on purpose'));
  });
});

describe('retired sources', () => {
  it('keeps a retired job with no event type in the list', () => {
    const report = { generated_at: '2026-12-04T00:00:00', counts: { retired: 1 }, sources: [{ source: 'cboe_chains', status: 'retired', why: 'chains end 19 Nov' }] };
    expect(retiredSources(report).map((s) => s.source)).toEqual(['cboe_chains']);
  });
});
