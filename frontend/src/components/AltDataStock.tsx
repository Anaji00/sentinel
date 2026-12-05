'use client';

/** What the alternative-data feeds hold on one stock, from /alt-data/stock/{ticker}. Shown only where there is something; never a signal. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { hasStockData, type SeriesLine, type StockAltData } from '../lib/altData';
import { SeriesList } from './AltDataSeries';
import { POLL } from './ui/DataProvider';

export function AltDataStock({ ticker }: { ticker: string }) {
  const { data } = useSWR<StockAltData>(`/alt-data/stock/${ticker}`, fetcher, { refreshInterval: POLL.rare });
  if (!data || !hasStockData(data)) return null;
  const lines = [data.attention, data.downloads].filter((l): l is SeriesLine => !!l);
  return (
    <section aria-label="Alternative data" className="space-y-2 rounded-md border border-line bg-raised p-4">
      <h2 className="text-head font-semibold text-ink">Alternative data</h2>
      {data.facts.length > 0 && (
        <ul className="space-y-1">
          {data.facts.map((f) => (
            <li key={f.feature} className="text-sm text-ink-dim">
              {f.text} <span className="text-micro text-ink-mute">({f.as_of})</span>
            </li>
          ))}
        </ul>
      )}
      {lines.length > 0 && <SeriesList lines={lines} />}
      {data.readings.length > 0 && (
        <ul className="space-y-1">
          {data.readings.map((r) => (
            <li key={r.headline} className="text-micro text-ink-mute">
              {r.occurred_at.slice(0, 10)} {r.headline}
            </li>
          ))}
        </ul>
      )}
      <p className="text-micro text-ink-mute">{data.note}</p>
    </section>
  );
}
