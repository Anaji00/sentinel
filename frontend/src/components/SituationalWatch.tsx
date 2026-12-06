'use client';

/** On Open-source intel: places, ships and aircraft the analysts flagged (nothing here has a price), and country and chokepoint risk. */

import React from 'react';
import useSWR from 'swr';
import { ApiError, fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import { feedWords, kindWords, pillarRows, reportedBy, riskOrder, type Situational } from '../lib/situational';
import { ClockTime } from './ui/ClockTime';
import { POLL } from './ui/DataProvider';
import { Fold } from './ui/Fold';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export default function SituationalWatch() {
  const { data, error, mutate } = useSWR<Situational>('/agents/swarm', fetcher, { refreshInterval: POLL.slow });
  const refused = error instanceof ApiError && error.status === 403 && !data;

  if (refused) {
    return (
      <p role="status" className="text-xs text-ink-mute">
        Your account does not have access to the analysts&apos; flagged places.
      </p>
    );
  }
  if (failedWithout(error, data)) return <PanelError what="the flagged places" onRetry={() => void mutate()} inline />;
  if (!data) return <LoadingLines lines={4} label="Loading the flagged places" />;

  const flagged = data.situational_consensus ?? [];
  const risk = data.country_risk?.items ? riskOrder(data.country_risk.items).slice(0, 15) : null;

  return (
    <div className="grid gap-4 xl:grid-cols-2">
      <section aria-label="Places, ships and aircraft the analysts flagged" className="min-w-0 space-y-2 rounded-md border border-line bg-raised p-4">
        <h2 className="text-head font-semibold text-ink">Places, ships and aircraft the analysts flagged</h2>
        <p className="text-micro text-ink-mute">None of these has a price, so no direction is given.</p>
        {flagged.length === 0 ? (
          <p className="text-sm text-ink-dim">Nothing flagged at the moment.</p>
        ) : (
          <ul className="max-h-96 divide-y divide-line overflow-y-auto">
            {flagged.map((s) => (
              <li key={s.entity_id} className="space-y-0.5 py-2 text-xs">
                <div className="flex items-baseline justify-between gap-3">
                  <span className="min-w-0 truncate text-sm text-ink">{s.display_name || s.entity_id}</span>
                  <span className="shrink-0 text-micro text-ink-mute">{kindWords(s.entity_kind)}</span>
                </div>
                {s.summary && <p className="text-ink-dim">{s.summary}</p>}
                <p className="text-micro text-ink-mute">
                  {reportedBy(s.contributing_agents)}
                  {s.admiralty_grade ? `; source grade ${s.admiralty_grade}` : ''}
                  {s.updated_at ? (
                    <>
                      ; <ClockTime value={s.updated_at} withDate seconds={false} />
                    </>
                  ) : null}
                </p>
              </li>
            ))}
          </ul>
        )}
      </section>

      <section aria-label="Country and chokepoint risk" className="min-w-0 space-y-2 rounded-md border border-line bg-raised p-4">
        <h2 className="text-head font-semibold text-ink">Country and chokepoint risk</h2>
        {risk === null ? (
          <p className="text-sm text-ink-dim">No reading yet. The first one comes once the collector has gathered enough to score.</p>
        ) : risk.length === 0 ? (
          <p className="text-sm text-ink-dim">The latest reading scores no country or chokepoint.</p>
        ) : (
          <>
            <p className="text-micro text-ink-mute">A score from 0 to 100 built from public feeds. It is background, not a forecast or a trading signal.</p>
            <ul className="max-h-96 divide-y divide-line overflow-y-auto">
              {risk.map((r) => (
                <li key={r.key} className="space-y-1 py-2 text-xs">
                  <div className="flex items-baseline justify-between gap-3">
                    <span className="min-w-0 truncate text-sm text-ink">{r.name}</span>
                    <span className="shrink-0 text-ink-dim">
                      <span className="font-mono text-ink">{formatNumber(r.composite_score, { decimals: 0 })}</span> {r.tier.toLowerCase()}
                    </span>
                  </div>
                  <p className="text-micro text-ink-mute">{feedWords(r.active_corroborating_feeds)}</p>
                  <Fold label="What the score is made of">
                    <ul className="space-y-1">
                      {pillarRows(r.pillars).map((p) => (
                        <li key={p.key} className="flex items-center gap-2">
                          <span className="w-40 shrink-0 truncate text-micro text-ink-dim">{p.label}</span>
                          <span className="relative h-1.5 flex-1 overflow-hidden rounded-full bg-overlay/50">
                            <span className="absolute inset-y-0 left-0 rounded-full bg-accent" style={{ width: `${p.value}%` }} />
                          </span>
                          <span className="w-8 shrink-0 text-right font-mono text-micro text-ink-mute">{formatNumber(p.value, { decimals: 0 })}</span>
                        </li>
                      ))}
                    </ul>
                  </Fold>
                </li>
              ))}
            </ul>
          </>
        )}
      </section>
    </div>
  );
}
