'use client';

/** The Caldara-Iacoviello geopolitical risk index, one sentence above the open-source stories. Background only. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { geoLine, type ModelChecks } from '../lib/platformHealth';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';

export default function GeoRiskLine() {
  const { data, error } = useSWR<ModelChecks>('/health/model-checks', fetcher, { refreshInterval: POLL.rare });
  if (failedWithout(error, data)) return <PanelError what="the geopolitical risk reading" inline />;
  if (!data?.geopolitical) return null;
  return (
    <p role="note" className="text-sm text-ink-dim">
      {geoLine(data.geopolitical)}{' '}
      <span className="text-micro text-ink-mute">Caldara and Iacoviello index; background only, not a trading signal.</span>
    </p>
  );
}
