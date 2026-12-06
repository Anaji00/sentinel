'use client';

/** US imports by port, satellite heat detections and who publishes each live macro release, from /alt-data/keyed and /alt-data/macro-sources. */

import React from 'react';
import useSWR from 'swr';
import { ApiError, fetcher } from '../lib/api';
import { fireAreas, publisherName, type KeyedFeeds, type MacroSources } from '../lib/altData';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import { POLL } from './ui/DataProvider';
import { EmptyState } from './ui/EmptyState';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function Feed<T>({ path, title, children }: { path: string; title: string; children: (data: T) => React.ReactNode }) {
  const { data, error, mutate } = useSWR<T>(path, fetcher, { refreshInterval: POLL.rare });
  const missing = error instanceof ApiError && error.status === 404 && !data;
  return (
    <section aria-label={title} className="min-w-0 space-y-2 rounded-md border border-line bg-raised p-4">
      <h2 className="text-head font-semibold text-ink">{title}</h2>
      {missing ? (
        <EmptyState kind="empty" title="Not on the running server yet" detail="It appears after the data service is next restarted." />
      ) : failedWithout(error, data) ? (
        <PanelError what={title.toLowerCase()} onRetry={() => void mutate()} inline />
      ) : !data ? (
        <LoadingLines lines={3} label={`Loading ${title.toLowerCase()}`} />
      ) : (
        children(data)
      )}
    </section>
  );
}

export default function AltDataKeyed() {
  return (
    <div className="grid gap-5 xl:grid-cols-2">
      <Feed<KeyedFeeds> path="/alt-data/keyed" title="US imports by port">
        {(data) => (
          <>
            {data.ports.length ? (
              <>
                <p className="text-sm text-ink-dim">Largest ports by import value in {data.port_month?.slice(0, 7)}, the newest month stored.</p>
                <ul className="max-h-96 divide-y divide-line overflow-y-auto">
                  {data.ports.map((p) => (
                    <li key={p.port} className="flex items-baseline gap-3 py-1.5">
                      <span className="min-w-0 flex-1 truncate text-sm text-ink">{p.port_name}</span>
                      <span className="font-mono text-xs text-ink">{p.value_usd == null ? 'n/a' : `$${formatNumber(p.value_usd / 1e9, { decimals: 1 })} bn`}</span>
                    </li>
                  ))}
                </ul>
              </>
            ) : (
              <EmptyState kind="empty" title="No port figures stored yet" detail="The feed needs its free key and loads the oldest months first." />
            )}
            <p className="text-micro text-ink-mute">{data.notes.census_ports}</p>
          </>
        )}
      </Feed>
      <Feed<KeyedFeeds> path="/alt-data/keyed" title="Heat seen by satellite">
        {(data) => (
          <>
            {data.fires.length ? (
              <ul className="max-h-96 divide-y divide-line overflow-y-auto">
                {fireAreas(data.fires).map((a) => (
                  <li key={a.area} className="flex items-center gap-3 py-1.5">
                    <div className="min-w-0 flex-1">
                      <div className="truncate text-sm text-ink">{a.area.replace(/_/g, ' ')}</div>
                      {/* Counted, not drawn: a few days of readings are not a trend. */}
                      <div className="text-micro text-ink-mute">
                        latest {a.day}; {formatNumber(a.history.reduce((sum, n) => sum + n, 0), { decimals: 0 })} over {a.history.length} day(s) observed
                      </div>
                    </div>
                    <div className="w-24 text-right font-mono text-xs text-ink">{formatNumber(a.latest, { decimals: 0 })} spot{a.latest === 1 ? '' : 's'}</div>
                  </li>
                ))}
              </ul>
            ) : (
              <EmptyState kind="empty" title="No satellite readings stored yet" detail="The feed needs its free key." />
            )}
            <p className="text-micro text-ink-mute">{data.notes.nasa_fires}</p>
          </>
        )}
      </Feed>
      <Feed<MacroSources> path="/alt-data/macro-sources" title="Who each economic release comes from">
        {(data) => (
          <>
            {data.latest.length ? (
              <ul className="max-h-96 divide-y divide-line overflow-y-auto">
                {data.latest.map((r) => (
                  <li key={r.indicator} className="flex items-baseline gap-3 py-1.5">
                    <span className="min-w-0 flex-1 truncate font-mono text-xs text-ink">{r.indicator}</span>
                    <span className="text-xs text-ink">{publisherName(r.source)}</span>
                    <span className="text-micro text-ink-mute">{r.occurred_at.slice(0, 10)}</span>
                  </li>
                ))}
              </ul>
            ) : (
              <EmptyState kind="empty" title="No releases stored in the last 120 days" />
            )}
            <p className="text-micro text-ink-mute">
              {data.from_publishers.length} series are now read from the original publisher. {data.note}
            </p>
          </>
        )}
      </Feed>
    </div>
  );
}
