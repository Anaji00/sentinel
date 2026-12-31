'use client';

/** Every sensitive place on its own small chart with its one-word verdict, and the internet blackouts of the last day worldwide. */

import React from 'react';
import Link from 'next/link';
import { ComposableMap } from 'react-simple-maps';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import { coverBox, PLACE_BOX } from '../../lib/chart';
import { failedWithout } from '../../lib/dataHealth';
import { emptyWords, VERDICT_WORDS, type MapLayersResponse, type PlaceCard } from '../../lib/places';
import { decidingCount } from '../../lib/today';
import { Coast } from '../chart/Coast';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { PanelError } from '../ui/PanelError';
import { LoadingLines } from '../ui/Skeleton';
import { Updated } from '../ui/Updated';

function Blackouts() {
  const { data, error, mutate } = useSWR<MapLayersResponse>('/places/map', fetcher, { refreshInterval: POLL.rare });
  return (
    <section aria-label="Internet blackouts by country" className="gutter space-y-5 border-t border-line py-14">
      <h2 className="title-2 text-ink">Internet blackouts by country</h2>
      {failedWithout(error, data) ? (
        <PanelError what="internet blackouts" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={3} label="Loading internet blackouts" />
      ) : data.blackouts.items.length === 0 ? (
        <p className="text-ink-dim">{emptyWords(data.blackouts, 'No country lost a large part of its internet in the last 24 hours.')}</p>
      ) : (
        <ul className="grid gap-x-8 gap-y-2 sm:grid-cols-2 lg:grid-cols-3">
          {data.blackouts.items.map((b) => (
            <li key={b.country_code} className="flex items-baseline justify-between gap-3 border-t border-line pt-2">
              <span className="text-ink">{b.country}</span>
              <span className="text-sm text-ink-dim">
                {b.drop_pct !== null ? `down ${Math.round(b.drop_pct)}%` : b.level}, since <ClockTime value={b.since} withDate seconds={false} />
              </span>
            </li>
          ))}
        </ul>
      )}
      {data && (
        <p className="max-w-[60em] text-sm text-ink-dim">
          {data.blackouts.credit}. {data.blackouts.note} A drop can be a shutdown, a power cut or a cable fault; this does not say which.
        </p>
      )}
    </section>
  );
}

const W = 480;
const H = 300;

function SmallChart({ placeKey, name }: { placeKey: string; name: string }) {
  const box = PLACE_BOX[placeKey];
  if (!box) return <div className="unsurveyed aspect-[8/5] w-full" />;
  const view = coverBox(box, W, H);
  return (
    <ComposableMap
      projection="geoMercator"
      projectionConfig={{ scale: view.scale, center: view.center }}
      width={W}
      height={H}
      className="block w-full bg-sea"
      role="img"
      aria-label={`Sea chart of ${name}`}
    >
      <Coast geography={`/places/${placeKey}.json`} rim={12} />
    </ComposableMap>
  );
}

export default function PlacesIndex() {
  const { data, error, mutate } = useSWR<PlaceCard[]>('/places', fetcher, { refreshInterval: POLL.rare });
  return (
    <div>
      <div className="gutter pb-14">
        {failedWithout(error, data) ? (
          <PanelError what="the places" onRetry={() => void mutate()} />
        ) : !data ? (
          <LoadingLines lines={8} label="Loading the places" />
        ) : (
          <ul className="ruled">
            {data.map((p) => {
              const best = decidingCount(p);
              const pct = best?.ratio != null ? Math.round(best.ratio * 100) : null;
              const barPct = pct != null ? Math.max(2, Math.min(100, pct)) : null;
              const meterTone =
                pct == null ? 'bg-line' : pct < 40 ? 'bg-negative' : pct < 75 ? 'bg-caution' : 'bg-positive';
              return (
                <li key={p.key}>
                  <Link href={`/places/${p.key}`} className="group grid items-center gap-x-12 gap-y-5 py-8 sm:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
                    <SmallChart placeKey={p.key} name={p.name} />
                    <span className="space-y-2">
                      <span className="flex flex-wrap items-center gap-2">
                        <span className="text-head font-bold leading-tight text-ink group-hover:underline">{p.name}</span>
                        {p.attacks_7d != null && p.attacks_7d > 0 && (
                          <span className="rounded border border-negative/30 bg-negative/10 px-2 py-0.5 font-mono text-micro tabular-nums text-negative">
                            {p.attacks_7d} attack{p.attacks_7d === 1 ? '' : 's'} (7d)
                          </span>
                        )}
                      </span>
                      <span className={`title-2 block ${VERDICT_WORDS[p.verdict].tone}`}>{VERDICT_WORDS[p.verdict].word}</span>
                      {pct != null && barPct != null && (
                        <span className="block max-w-[24em] space-y-1 pt-0.5">
                          <span className="flex items-baseline justify-between font-mono text-micro tabular-nums text-ink-dim">
                            <span>Traffic vs normal</span>
                            <span className="text-ink font-semibold">{pct}%</span>
                          </span>
                          <span className="block h-2 w-full overflow-hidden rounded-full bg-inset">
                            <span className={`block h-full rounded-full ${meterTone}`} style={{ width: `${barPct}%` }} />
                          </span>
                        </span>
                      )}
                      <span className="block max-w-[36em] pt-1 text-ink">{p.headline}</span>
                      <span className="block max-w-[36em] text-ink-dim">{p.why}</span>
                    </span>
                  </Link>
                </li>
              );
            })}
          </ul>
        )}
        <Updated source="/places" pollMs={POLL.rare} />
      </div>
      <Blackouts />
    </div>
  );
}
