'use client';

/** The last 24 hours as a bar, with the stretches in which nothing was stored marked on it. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { gapMarks, gapSentence, spanLength, type GapReport } from '../lib/collectionGaps';
import { ClockTime } from './ui/ClockTime';
import { POLL } from './ui/DataProvider';

export function CollectionGaps() {
  const { data, error } = useSWR<GapReport>('/signals/gaps', fetcher, { refreshInterval: POLL.slow, revalidateOnFocus: false, shouldRetryOnError: false });
  if (error && !data) return <p className="text-micro text-ink-mute">Gaps in collection could not be checked just now.</p>;
  if (!data?.gaps) return null;
  if (data.gaps.length === 0) return <p className="text-micro text-ink-mute">{gapSentence(data)}</p>;
  return (
    <section aria-label="Gaps in collection" className="space-y-1.5">
      <p className="text-xs text-caution">{gapSentence(data)}</p>
      <div aria-hidden className="relative h-2 overflow-hidden rounded-full bg-accent/30">
        {gapMarks(data).map((m) => (
          <span key={m.gap.from} className="absolute inset-y-0 bg-caution" style={{ left: `${m.left}%`, width: `${m.width}%` }} />
        ))}
      </div>
      <details className="text-micro text-ink-mute">
        <summary className="cursor-pointer select-none hover:text-ink">When</summary>
        <ul className="space-y-0.5 pt-1">
          {data.gaps.map((g) => (
            <li key={g.from}>
              <ClockTime value={g.from} withDate seconds={false} /> to <ClockTime value={g.to} withDate seconds={false} />, {spanLength(g.minutes)}
            </li>
          ))}
        </ul>
      </details>
    </section>
  );
}

export default CollectionGaps;
