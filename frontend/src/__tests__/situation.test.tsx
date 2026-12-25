import { describe, expect, it, vi } from 'vitest';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { postureHeadline, TodayOverview } from '../components/TodayOverview';
import { ShockSimulator } from '../components/ShockSimulator';
import { TickerHero } from '../components/TickerHero';
import { disruptionLine, emptyEventsWords, noOverlapLines, notReadLine, postureLabel, readSituation, trafficLine } from '../lib/situation';

vi.mock('next/navigation', () => ({ useRouter: () => ({ push: () => undefined }), useSearchParams: () => new URLSearchParams() }));

const calm = { executive_digest: { threat_posture: 'CALM', active_crisis_count: 0 }, macro_regime: { regime: 'risk_on_expansion' } };
const CALM_CLAIM = /markets calm|lanes clear|normal market|\bCALM\b|no crisis pattern|no major disruption/i;

describe('what a page says about disruptions', () => {
  it('claims calm only when the answer arrived and nothing was unread', () => {
    const v = readSituation({ ...calm, not_read: [] }, undefined);
    expect(postureHeadline(v)).toBe('Markets calm');
    expect(postureLabel(v)).toBe('CALM');
    expect(disruptionLine(v)).toBe('No crisis pattern found right now');
    expect(notReadLine(v)).toBeNull();
    expect(v.regime).toBe('risk_on_expansion');
  });

  it('never claims calm while loading or after a failed request', () => {
    const loading = readSituation(undefined, undefined);
    const failed = readSituation(undefined, new Error('503'));
    for (const v of [loading, failed]) {
      expect(`${postureHeadline(v)} ${postureLabel(v)} ${disruptionLine(v)}`).not.toMatch(CALM_CLAIM);
      expect(v.regime).toBeNull();
    }
    expect(postureHeadline(loading)).toBe('Checking…');
    expect(postureHeadline(failed)).toBe('Could not be read');
    expect(readSituation({}, undefined).state).toBe('failed');
  });

  it('names what was not read instead of claiming calm', () => {
    const v = readSituation({ ...calm, not_read: ['internet outages', 'market volatility'] }, undefined);
    expect(postureHeadline(v)).toBe('Not enough data to say');
    expect(postureLabel(v)).toBe('NOT READ');
    expect(disruptionLine(v)).toBe('No crisis pattern found in the sources that answered');
    expect(notReadLine(v)).toBe('Not read: internet outages, market volatility.');
    expect(v.regime).toBeNull();
    // A gateway that does not say what it read is not taken as having read everything.
    expect(readSituation(calm, undefined).posture).toBeNull();
  });

  it('keeps a warning when other sources are missing, and older data after a failed refresh', () => {
    const v = readSituation({ executive_digest: { threat_posture: 'ELEVATED', active_crisis_count: 1 }, not_read: ['ship traffic'] }, undefined);
    expect(postureHeadline(v)).toBe('Elevated risk');
    expect(disruptionLine(v)).toBe('1 active disruption right now');
    expect(readSituation({ ...calm, not_read: [] }, new Error('503')).posture).toBe('CALM');
  });
});

describe('straits that are not open', () => {
  const place = (key: string, name: string, level: number | null, attacks_7d = 0) => ({ key, name, verdict: 'unclear' as const, headline: '', level, attacks_7d });
  const room = { executive_digest: { threat_posture: 'ELEVATED', active_crisis_count: 0 }, not_read: [], ship_traffic_to: '2025-12-20' };

  it('leads with the emptiest one and dates the counts', () => {
    const v = readSituation({ ...room, places: [place('suez', 'Suez Canal', 0.58), place('hormuz', 'Strait of Hormuz', 0.04)] }, undefined);
    expect(v.places[0].key).toBe('hormuz');
    expect(disruptionLine(v)).toBe('Strait of Hormuz at 4% of normal ship traffic');
    expect(trafficLine(v)).toBe('Ship traffic against normal: Strait of Hormuz 4%, Suez Canal 58%. Ships counted to 20 December.');
    expect(`${postureHeadline(v)} ${postureLabel(v)} ${disruptionLine(v)}`).not.toMatch(CALM_CLAIM);
  });

  it('names attacks where traffic is near normal, and says nothing of a place nobody counted', () => {
    expect(disruptionLine(readSituation({ ...room, places: [place('x', 'Black Sea', 0.9, 2)] }, undefined))).toBe('Black Sea: 2 attacks on ships this week');
    expect(disruptionLine(readSituation({ ...room, places: [place('x', 'Black Sea', null)] }, undefined))).toBe('No crisis pattern found right now');
  });

  it('says what the portfolio check rests on, and that a long-empty strait can escape it', () => {
    const lines = noOverlapLines(6, [place('hormuz', 'Strait of Hormuz', 0.04), place('black-sea', 'Black Sea', 0.9, 2)], ['conflict news']);
    expect(lines).toEqual([
      'None of the crisis patterns we check is active for these 6 stocks.',
      'Strait of Hormuz at 4% of normal ship traffic. The check compares ship traffic with the last 30 days only, so it can miss a strait that emptied before that.',
      'Not read: conflict news.',
    ]);
    expect(noOverlapLines(1, [], [])).toEqual(['None of the crisis patterns we check is active for this stock.']);
    expect(noOverlapLines(1, [], undefined)[1]).toContain('not known');
  });

  it('names a source calm does not rest on without withdrawing calm', () => {
    const v = readSituation({ ...calm, not_read: [], also_not_read: ['ReliefWeb (not set up)'] }, undefined);
    expect(v.posture).toBe('CALM');
    expect(notReadLine(v)).toBe('Not read: ReliefWeb (not set up).');
  });
});

describe('an empty events list', () => {
  const base = { waiting: 0, failed: 0, sources: 4, connected: true, narrowed: false };
  it('says quiet only when every source answered and the feed is connected', () => {
    expect(emptyEventsWords(base)).toContain('connected and quiet');
    for (const s of [{ waiting: 4 }, { failed: 4 }, { failed: 1 }, { connected: false }, { narrowed: true }]) {
      expect(emptyEventsWords({ ...base, ...s })).not.toContain('quiet');
    }
    expect(emptyEventsWords({ ...base, failed: 4 })).toContain('could not be loaded');
    expect(emptyEventsWords({ ...base, connected: false })).toContain('not connected');
  });
});

describe('first paint, before any answer', () => {
  const draw = (node: React.ReactElement) => renderToStaticMarkup(<SWRConfig value={{ provider: () => new Map() }}>{node}</SWRConfig>);
  it('makes no calm claim on the home page or the what-if page', () => {
    expect(draw(<TodayOverview />)).not.toMatch(CALM_CLAIM);
    expect(draw(<ShockSimulator />)).not.toMatch(CALM_CLAIM);
  });
  it('does not say a stock was quiet', () => {
    const html = draw(<TickerHero symbol="NVDA" />);
    expect(html).toContain('Loading recent activity');
    expect(html).not.toMatch(/No unusual activity|No active call/);
  });
});
