'use client';

/** Rows of alternative-data series: latest figure, change on a year earlier and a short history. */

import React from 'react';
import { changeText, type SeriesLine } from '../lib/altData';
import { formatNumber } from '../lib/format';
import { EmptyState } from './ui/EmptyState';
import { Sparkline } from './ui/Sparkline';

export function SeriesList({ lines }: { lines: SeriesLine[] }) {
  if (lines.length === 0) return <EmptyState kind="empty" title="Nothing stored yet" detail="The first load follows the collector's start." />;
  return (
    <ul className="divide-y divide-line">
      {lines.map((l) => (
        <li key={l.key} className="flex items-center gap-3 py-1.5">
          <div className="min-w-0 flex-1">
            <div className="truncate text-sm text-ink">{l.label}</div>
            <div className="text-micro text-ink-mute">to {l.as_of}</div>
          </div>
          <Sparkline values={l.history} width={72} height={24} label={l.label} />
          <div className="w-28 text-right font-mono text-xs text-ink">
            {formatNumber(l.value, { decimals: l.value >= 100 ? 0 : 1 })} {l.unit}
          </div>
          <div className="w-20 text-right font-mono text-xs text-ink-dim" title="Against a year earlier">
            {changeText(l)}
          </div>
        </li>
      ))}
    </ul>
  );
}
