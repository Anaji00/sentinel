'use client';

/** Every sensitive place with its one-word verdict, and the internet blackouts of the last day worldwide. */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import { failedWithout } from '../../lib/dataHealth';
import { emptyWords, VERDICT_WORDS, type MapLayersResponse, type PlaceCard } from '../../lib/places';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { PanelError } from '../ui/PanelError';
import { LoadingLines } from '../ui/Skeleton';
import { Updated } from '../ui/Updated';

function Blackouts() {
  const { data, error, mutate } = useSWR<MapLayersResponse>('/places/map', fetcher, { refreshInterval: POLL.rare });
  return (
    <section aria-label="Internet blackouts by country" className="space-y-3">
      <h2 className="font-serif text-2xl text-ink">Internet blackouts by country</h2>
      {failedWithout(error, data) ? (
        <PanelError what="internet blackouts" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={3} label="Loading internet blackouts" />
      ) : data.blackouts.items.length === 0 ? (
        <p className="text-sm text-ink-dim">{emptyWords(data.blackouts, 'No country lost a large part of its internet in the last 24 hours.')}</p>
      ) : (
        <ul className="grid gap-x-8 gap-y-2 text-sm sm:grid-cols-2 lg:grid-cols-3">
          {data.blackouts.items.map((b) => (
            <li key={b.country_code} className="flex items-baseline justify-between gap-3 border-t border-line pt-2">
              <span className="text-ink">{b.country}</span>
              <span className="text-xs text-ink-dim">
                {b.drop_pct !== null ? `down ${Math.round(b.drop_pct)}%` : b.level}, since <ClockTime value={b.since} withDate seconds={false} />
              </span>
            </li>
          ))}
        </ul>
      )}
      {data && (
        <p className="text-xs text-ink-mute">
          {data.blackouts.credit}. {data.blackouts.note} A drop can be a shutdown, a power cut or a cable fault; this does not say which.
        </p>
      )}
    </section>
  );
}

export default function PlacesIndex() {
  const { data, error, mutate } = useSWR<PlaceCard[]>('/places', fetcher, { refreshInterval: POLL.rare });
  return (
    <div className="space-y-10">
      {failedWithout(error, data) ? (
        <PanelError what="the places" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={8} label="Loading the places" />
      ) : (
        <ul className="divide-y divide-line">
          {data.map((p) => (
            <li key={p.key}>
              <Link href={`/places/${p.key}`} className="grid gap-1 py-4 hover:bg-raised/40 sm:grid-cols-[14rem_1fr] sm:gap-6">
                <span>
                  <span className="block text-base font-semibold text-ink">{p.name}</span>
                  <span className={`font-serif text-2xl ${VERDICT_WORDS[p.verdict].tone}`}>{VERDICT_WORDS[p.verdict].word}</span>
                </span>
                <span className="space-y-1 text-sm">
                  <span className="block text-ink">{p.headline}</span>
                  <span className="block text-xs text-ink-mute">{p.why}</span>
                </span>
              </Link>
            </li>
          ))}
        </ul>
      )}
      <Blackouts />
      <Updated source="/places" pollMs={POLL.rare} />
    </div>
  );
}
