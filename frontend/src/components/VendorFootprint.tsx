'use client';

/** What public records hold about one surveillance vendor, from /civic/vendor/{vendor}: counts and sums, no score. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import type { VendorFootprintResponse } from '../lib/intelHub';
import { Card } from './ui/Card';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const whole = (n: number): string => formatNumber(n, { decimals: 0 });

export default function VendorFootprint({ vendor }: { vendor: string }) {
  const { data, error, mutate } = useSWR<VendorFootprintResponse>(`/api/v1/civic/vendor/${encodeURIComponent(vendor)}`, fetcher);
  return (
    <Card className="p-4 space-y-2">
      <h3 className="text-xs font-bold uppercase tracking-wider text-ink">Public records for {vendor}</h3>
      {failedWithout(error, data) ? (
        <PanelError what={`the records for ${vendor}`} onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={3} label={`Loading the records for ${vendor}`} />
      ) : (
        <div className="space-y-1.5 text-xs">
          <p className="text-ink">
            {whole(data.mapped_devices)} mapped devices; {whole(data.agency_count)} agencies in {whole(data.state_count)} states.
          </p>
          <p className="text-ink">
            {whole(data.federal_contracts_count)} federal awards (${whole(data.federal_contracts_usd)}); {whole(data.lobbying_filings_count)} lobbying
            filings (${whole(data.lobbying_usd)}); {whole(data.court_cases_count)} court cases naming it.
          </p>
          {data.technologies.length > 0 && <p className="text-ink-dim">Technology on record: {data.technologies.join(', ')}</p>}
          <p className="text-micro text-ink-mute">
            Matched by name, so a similar company name can be counted. A zero means nothing was found here, not that nothing exists.
          </p>
        </div>
      )}
    </Card>
  );
}
