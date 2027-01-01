'use client';

/**
 * The headline for Calls, Markets and Intel. Each reads an endpoint the page already uses (so the browser shares
 * the request) and says so plainly when it cannot be read, never a blank gap that looks like zero.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { marketSession } from '../lib/marketSession';
import { failedWithout } from '../lib/dataHealth';
import { callsHeadline, intelHeadline, marketClaim, marketHeadline, type HeadlineView, type UnheardArea } from '../lib/headlines';
import { POLL } from './ui/DataProvider';
import { Headline } from './ui/Headline';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function Shell({ view, error, data, what }: { view: HeadlineView | null; error: unknown; data: unknown; what: string }) {
  if (failedWithout(error, data)) {
    return (
      <div className="space-y-3">
        <p className="title-1 text-ink">Not read just now</p>
        <PanelError what={what} inline />
      </div>
    );
  }
  if (!data) return <LoadingLines lines={1} label={`Loading ${what}`} />;
  return view ? <Headline view={view} /> : null;
}

export function CallsHeadline() {
  const { data, error } = useSWR<{ board: { net: number; confidence?: string | null }[]; model_as_of?: string | null }>('/signals/matrix', fetcher, { refreshInterval: POLL.standard });
  return <Shell view={callsHeadline(data?.board, data?.model_as_of, new Date())} error={error} data={data} what="today's count" />;
}

export function MarketsHeadline() {
  const { data, error } = useSWR<{ pulse?: { spy_change_pct?: number | null; regime?: string | null; spy_session?: string | null } }>('/predictions/recommendations', fetcher, {
    refreshInterval: POLL.standard,
  });
  return <Shell view={marketClaim(marketHeadline(data?.pulse, marketSession(new Date()).state))} error={error} data={data} what="the market today" />;
}

export function IntelHeadline() {
  const zones = useSWR<{ zones?: unknown[] }>('/conflict-zones', fetcher, { refreshInterval: POLL.standard });
  const ships = useSWR<{ count?: number; dark?: number; not_heard?: UnheardArea[] | null }>('/vessels/live', fetcher, { refreshInterval: POLL.standard });
  const view = intelHeadline(zones.data?.zones?.length, ships.data?.count, ships.data?.dark, ships.data?.not_heard);
  return <Shell view={view} error={zones.error} data={zones.data} what="the conflict zone count" />;
}
