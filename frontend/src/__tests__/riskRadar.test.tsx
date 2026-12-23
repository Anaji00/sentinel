import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { beforeEach, describe, expect, it, vi } from 'vitest';

const feed = vi.hoisted(() => ({ data: undefined as unknown }));
vi.mock('swr', () => ({ default: () => ({ data: feed.data, error: undefined, isLoading: false, mutate: () => {} }) }));

import { RiskRadarPanel } from '../components/PublicDataPack';

const quiet = {
  fdic_bank_stress: [],
  sec_red_flags: [],
  cyber_breaches: [],
  clinical_trials: [],
  aviation_sightings: [],
  active_cloud_outages: [],
  unavailable: [] as string[],
};
const outage = { outage_id: 'a', provider: 'AWS', indicator: 'major', active_incidents: 1, observed_date: '2026-12-23' };

describe('RiskRadarPanel', () => {
  beforeEach(() => {
    feed.data = quiet;
  });

  it('says nothing is current only when every domain was read', () => {
    expect(renderToStaticMarkup(<RiskRadarPanel />)).toContain('No current bank stress');
  });

  it('names a domain that could not be read instead of calling it clear', () => {
    feed.data = { ...quiet, unavailable: ['cyber_breaches'] };
    const html = renderToStaticMarkup(<RiskRadarPanel />);
    expect(html).toContain('Could not be read: Disclosed breaches.');
    expect(html).not.toContain('No current bank stress');
  });

  it('marks a full list as at least that many', () => {
    feed.data = { ...quiet, active_cloud_outages: Array(15).fill(outage) };
    const html = renderToStaticMarkup(<RiskRadarPanel />);
    expect(html).toContain('1 of 6 lit');
    expect(html).toContain('15+');
  });
});
