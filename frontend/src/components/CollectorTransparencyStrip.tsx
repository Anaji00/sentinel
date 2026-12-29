'use client';

/**
 * Collector Transparency Strip (#12):
 * Shows all 14 collector services, 12 external public-data fetchers,
 * DLQ deferred/replay queue depths, and telemetry integrity status.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCompact, formatNumber } from '../lib/format';
import { Badge, type BadgeVariant } from './ui/Badge';
import { POLL } from './ui/DataProvider';
import { Disclosure } from './ui/Disclosure';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export interface CollectorStatusRow {
  service: string;
  domain: string;
  sources: string;
  events_24h: number | null;
  newest_at: string | null;
  status: 'live' | 'quiet' | 'unknown';
}

export interface ExternalFetcherRow {
  name: string;
  table: string;
  rows: number | null;
  latest: string | null;
  status: 'populated' | 'empty' | 'unavailable' | 'unknown';
}

export interface CollectorTransparencyResponse {
  collector_count: number;
  fetcher_count: number;
  collectors: CollectorStatusRow[];
  external_fetchers: ExternalFetcherRow[];
  dlq: {
    deferred: number | null;
    replay_queue: number | null;
  };
  integrity: Record<string, unknown> | null;
  unavailable: string[];
}

const COLLECTOR_BADGE: Record<CollectorStatusRow['status'], { variant: BadgeVariant; label: string }> = {
  live: { variant: 'success', label: 'Active' },
  quiet: { variant: 'neutral', label: 'Quiet 24h' },
  unknown: { variant: 'warning', label: 'Unread' },
};

const FETCHER_BADGE: Record<ExternalFetcherRow['status'], { variant: BadgeVariant; label: string }> = {
  populated: { variant: 'success', label: 'Stored' },
  empty: { variant: 'neutral', label: 'Empty' },
  unavailable: { variant: 'warning', label: 'Unavailable' },
  unknown: { variant: 'warning', label: 'Unread' },
};

export function CollectorTransparencyView({ data }: { data: CollectorTransparencyResponse }) {
  const liveCount = data.collectors.filter((c) => c.status === 'live').length;
  const popCount = data.external_fetchers.filter((f) => f.status === 'populated').length;
  const integrityOk =
    data.integrity && typeof data.integrity.ok === 'boolean' ? data.integrity.ok : null;

  return (
    <section
      aria-label="Collector transparency strip"
      className="rounded-md border border-line bg-raised p-4 space-y-4"
    >
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h2 className="text-head font-bold leading-tight text-ink">
            Collector and data-feed transparency
          </h2>
          <p className="text-xs text-ink-dim">
            All {data.collector_count} collector services and {data.fetcher_count} public-data fetchers feeding Sentinel, plus queue depth and integrity checks.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          <Badge variant={liveCount > 0 ? 'success' : 'neutral'}>
            {liveCount}/{data.collector_count} collectors active (24h)
          </Badge>
          <Badge variant={popCount > 0 ? 'info' : 'neutral'}>
            {popCount}/{data.fetcher_count} public tables populated
          </Badge>
          {data.dlq.deferred != null && (
            <Badge variant={data.dlq.deferred > 0 ? 'warning' : 'neutral'}>
              Deferred queue: {formatNumber(data.dlq.deferred, { decimals: 0 })}
            </Badge>
          )}
          {data.dlq.replay_queue != null && (
            <Badge variant={data.dlq.replay_queue > 0 ? 'info' : 'neutral'}>
              Replay queue: {formatNumber(data.dlq.replay_queue, { decimals: 0 })}
            </Badge>
          )}
          {integrityOk !== null && (
            <Badge variant={integrityOk ? 'success' : 'anomaly'}>
              {integrityOk ? 'Integrity check passed' : 'Integrity check flagged'}
            </Badge>
          )}
        </div>
      </div>

      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-3">
        {data.collectors.map((c) => {
          const cfg = COLLECTOR_BADGE[c.status];
          return (
            <div key={c.service} className="rounded-lg border border-line bg-inset p-3 space-y-1 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="font-mono font-semibold text-ink">{c.service}</span>
                <Badge variant={cfg.variant}>{cfg.label}</Badge>
              </div>
              <div className="font-medium text-ink-dim">{c.domain}</div>
              <div className="text-micro text-ink-mute">{c.sources}</div>
              <div className="flex items-center justify-between gap-2 pt-1 text-micro font-mono text-ink-mute tabular-nums">
                <span>
                  {c.events_24h != null
                    ? `${c.events_24h >= 1000 ? formatCompact(c.events_24h) : formatNumber(c.events_24h, { decimals: 0 })} events (24h)`
                    : ABSENT}
                </span>
                <span>{c.newest_at ? c.newest_at.slice(0, 16).replace('T', ' ') : ABSENT}</span>
              </div>
            </div>
          );
        })}
      </div>

      <Disclosure variant="row" label={`External public-data fetchers (${data.external_fetchers.length})`}>
        <div className="grid grid-cols-1 gap-2 pt-2 sm:grid-cols-2 lg:grid-cols-3">
          {data.external_fetchers.map((f) => {
            const cfg = FETCHER_BADGE[f.status];
            return (
              <div key={f.table} className="rounded-lg border border-line bg-inset p-2.5 text-xs space-y-1">
                <div className="flex items-center justify-between gap-2">
                  <span className="font-semibold text-ink">{f.name}</span>
                  <Badge variant={cfg.variant}>{cfg.label}</Badge>
                </div>
                <div className="flex items-center justify-between text-micro font-mono text-ink-mute tabular-nums">
                  <span>
                    {f.rows != null
                      ? `${f.rows >= 1000 ? formatCompact(f.rows) : formatNumber(f.rows, { decimals: 0 })} rows`
                      : ABSENT}
                  </span>
                  <span>{f.latest ? f.latest.slice(0, 10) : ABSENT}</span>
                </div>
              </div>
            );
          })}
        </div>
      </Disclosure>
    </section>
  );
}

export function CollectorTransparencyStrip() {
  const { data, error, mutate } = useSWR<CollectorTransparencyResponse>(
    '/health/collectors',
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  if (failedWithout(error, data)) {
    return <PanelError inline what="collector transparency" onRetry={() => void mutate()} />;
  }
  if (!data) {
    return <LoadingLines lines={3} label="Loading collector transparency" />;
  }
  return <CollectorTransparencyView data={data} />;
}

export default CollectorTransparencyStrip;
