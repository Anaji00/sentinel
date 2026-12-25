import { describe, expect, it, vi } from 'vitest';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { postureHeadline, TodayOverview } from '../components/TodayOverview';
import { ShockSimulator } from '../components/ShockSimulator';
import { TickerHero } from '../components/TickerHero';
import { disruptionLine, emptyEventsWords, notReadLine, postureLabel, readSituation } from '../lib/situation';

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
