import React from 'react';
import { renderToString } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it } from 'vitest';
import PatternList from '../components/PatternList';
import SituationalWatch from '../components/SituationalWatch';
import { filterAlerts } from '../lib/divergence';
import { digestParts, patternLines, splitPatterns } from '../lib/patterns';

const finding = {
  correlation_id: 'p1',
  rule_name: 'Pattern: Quiet insider buying',
  detected_at: '2026-12-05T19:40:00Z',
  description: 'No cause found in what is stored.\nWill check after 1 session: size of move',
  tags: ['pattern'],
};
const digest = {
  correlation_id: 'd1',
  rule_name: 'Pattern Digest',
  detected_at: '2026-12-05T21:00:00Z',
  description: 'New pattern findings in 24 hours: 2.\n- First finding\nChecks that came due ("held": moved more than usual):\n- Insider, after 1: 3 of 5 held',
  tags: ['pattern_digest'],
};

describe('pattern alerts', () => {
  it('are left out of the main feed and found under their own filter', () => {
    const alerts = [finding, digest, { correlation_id: 'x', rule_name: 'Other', tags: [] }];
    expect(filterAlerts(alerts, 'all').map((a) => a.correlation_id)).toEqual(['x']);
    expect(filterAlerts(alerts, 'other').map((a) => a.correlation_id)).toEqual(['x']);
    expect(filterAlerts(alerts, 'patterns').map((a) => a.correlation_id)).toEqual(['p1', 'd1']);
  });

  it('separates the cause from the checks still to come', () => {
    expect(patternLines(finding.description)).toEqual({ cause: ['No cause found in what is stored.'], checks: ['Will check after 1 session: size of move'] });
  });

  it('reads the digest as findings and due checks', () => {
    const d = digestParts(digest.description);
    expect(d.found).toEqual(['First finding']);
    expect(d.due).toEqual(['Insider, after 1: 3 of 5 held']);
    expect(splitPatterns([finding, digest]).digest?.correlation_id).toBe('d1');
  });

  it('shows the digest first and drops the prefix from a finding', () => {
    const html = renderToString(<PatternList alerts={[finding, digest]} />);
    expect(html.indexOf('First finding')).toBeLessThan(html.indexOf('Quiet insider buying'));
    expect(html).not.toContain('Pattern: Quiet');
  });
});

describe('flagged places and risk', () => {
  const render = (country_risk: unknown) =>
    renderToString(
      <SWRConfig value={{ fallback: { '/agents/swarm': { situational_consensus: [{ entity_id: 'HORMUZ', entity_kind: 'chokepoint', contributing_agents: 1 }], country_risk } } }}>
        <SituationalWatch />
      </SWRConfig>,
    ).replace(/<!-- -->/g, '');

  it('calls a single analyst a lead and says when there is no risk reading', () => {
    const html = render(null);
    expect(html).toContain('a lead, not agreement');
    expect(html).toContain('No reading yet');
  });

  it('lists a scored country with what backs it', () => {
    const html = render({ items: [{ key: 'YEM', name: 'Yemen', kind: 'country', composite_score: 61.4, tier: 'ALERT', pillars: { maritime_disruption: 80 }, active_corroborating_feeds: ['portwatch'] }] });
    for (const text of ['Yemen', '61', 'alert', 'Backed by portwatch', 'Shipping']) expect(html).toContain(text);
  });
});
