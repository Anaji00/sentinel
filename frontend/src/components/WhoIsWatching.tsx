'use client';

/**
 * The country behind the town page: who is watching the public, who works with immigration enforcement, who is paid for it,
 * and what happened this week.
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';
import { fetcher } from '../lib/api';
import { formatCompact, formatNumber } from '../lib/format';
import { Band } from './chart/pieces';
import { TickerChip } from './ui/TickerChip';
import { LoadingLines } from './ui/Skeleton';

interface CivicSummary {
  totals: { devices: number; agencies: number };
}

interface LegalTotals {
  totals?: { vehicles?: number | string | null; portals?: number; ice_287g_agencies?: number };
}

export interface MoneyTotal {
  kind: string;
  matched: string;
  awards: number;
  total: number;
}

interface FeedItem {
  kind: string;
  at: string | null;
  title: string;
  url: string | null;
}

const FEED_WORD: Record<string, string> = {
  news: 'News',
  finding: 'Legal finding',
  portal_dropped: 'Dropped Flock',
  portal_new: 'New Flock page',
  drone_waiver: 'Drone permit',
  federal_award: 'Federal money',
  deployment: 'New deployment',
  court_case: 'Court case',
  lobbying: 'Lobbying',
};

/** A count the API may send as a string (it overflows a 32-bit int). */
export function asCount(v: number | string | null | undefined): number | null {
  if (v == null || v === '') return null;
  const n = typeof v === 'number' ? v : Number(v);
  return Number.isFinite(n) ? n : null;
}

/** The surveillance vendors paid most in federal contracts, largest first,
 * each with its share of the largest for the bar beside it. */
export function topVendors(totals: MoneyTotal[] | undefined, n = 4): (MoneyTotal & { share: number })[] {
  const contracts = (totals ?? []).filter((t) => t.kind === 'contract' && t.total > 0).sort((a, b) => b.total - a.total);
  const max = contracts[0]?.total ?? 0;
  return contracts.slice(0, n).map((t) => ({ ...t, share: max ? t.total / max : 0 }));
}

function Fact({ value, label, href }: { value: string; label: string; href: string }) {
  return (
    <Link href={href} className="group block border-t-4 border-tide pt-4">
      <span className="title-2 block group-hover:underline">{value}</span>
      <span className="mt-2 block max-w-[19em] leading-snug">{label}</span>
    </Link>
  );
}

export function WhoIsWatching() {
  const { data: summary } = useSWR<CivicSummary>('/civic/summary', fetcher);
  const { data: legal } = useSWR<LegalTotals>('/civic/legal?limit=1', fetcher);
  const { data: money, error: moneyError, mutate: retryMoney } = useSWR<{ totals: MoneyTotal[] }>('/civic/money?limit=1', fetcher);
  const { data: feed, error: feedError } = useSWR<{ items: FeedItem[] }>('/civic/feed?days=7', fetcher);

  const vehicles = asCount(legal?.totals?.vehicles);
  const vendors = topVendors(money?.totals);
  const vendorTotal = (money?.totals ?? []).filter((t) => t.kind === 'contract').reduce((s, t) => s + t.total, 0);
  const latest = (feed?.items ?? []).slice(0, 4);

  return (
    <>
      <Band>
        <h2 className="title-2">Watching, by the number</h2>
        <div className="mt-9 grid gap-x-8 gap-y-9 sm:grid-cols-2 lg:grid-cols-4">
          <Fact
            value={vehicles != null ? formatCompact(vehicles, { decimals: vehicles >= 1e9 ? 1 : 0 }) : 'Not read'}
            label={`cars logged by plate readers in 30 days, counted only from the ${
              legal?.totals?.portals != null ? `${formatNumber(legal.totals.portals, { decimals: 0 })} ` : ''
            }police departments that publish the figure`}
            href="/watch#accountability"
          />
          <Fact value={summary ? formatNumber(summary.totals.devices, { decimals: 0 }) : 'Not read'} label="plate readers and gunshot microphones mapped by volunteers" href="/watch" />
          <Fact
            value={legal?.totals?.ice_287g_agencies != null ? formatNumber(legal.totals.ice_287g_agencies, { decimals: 0 }) : 'Not read'}
            label="local agencies signed up to help immigration enforcement (287(g))"
            href="/watch#accountability"
          />
          <Fact value={vendorTotal ? `$${formatCompact(vendorTotal, { decimals: 1 })}` : 'Not read'} label="in federal contracts to surveillance companies" href="/watch#money" />
        </div>
      </Band>
      <section aria-label="Who is paid, and this week" className="gutter grid gap-x-16 gap-y-12 py-14 lg:grid-cols-2">
        <div className="space-y-5">
          <h2 className="title-3 text-ink">Who is paid</h2>
          {vendors.length === 0 ? (
            failedWithout(moneyError, money) ? (
              <PanelError inline what="contract totals" onRetry={() => void retryMoney()} />
            ) : (
              <LoadingLines />
            )
          ) : (
            <ul className="space-y-4">
              {vendors.map((v) => (
                <li key={v.matched}>
                  <div className="flex items-baseline justify-between gap-3">
                    <span className="font-bold text-ink">
                      {v.matched}
                      <TickerChip vendor={v.matched} />
                    </span>
                    <span className="font-bold tabular-nums text-ink">${formatCompact(v.total, { decimals: 1 })}</span>
                  </div>
                  <div className="mt-1.5 h-4 bg-accent" style={{ width: `${Math.max(1, v.share * 100)}%` }} />
                  <p className="mt-1 text-sm text-ink-dim">{formatNumber(v.awards, { decimals: 0 })} federal contracts</p>
                </li>
              ))}
            </ul>
          )}
        </div>
        <div className="space-y-5">
          <h2 className="title-3 text-ink">This week</h2>
          {latest.length === 0 ? (
            <p className="text-ink-dim">{feed ? 'Nothing new was recorded this week.' : feedError ? "This week's items could not be read." : 'Reading…'}</p>
          ) : (
            <ul className="ruled">
              {latest.map((i, n) => (
                <li key={i.url ?? n} className="py-3">
                  {i.url ? (
                    <a href={i.url} target="_blank" rel="noopener noreferrer" className="font-semibold text-ink hover:underline">
                      {i.title}
                    </a>
                  ) : (
                    <span className="font-semibold text-ink">{i.title}</span>
                  )}
                  <span className="block text-sm text-ink-dim">{FEED_WORD[i.kind] ?? i.kind}</span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </section>
    </>
  );
}

export default WhoIsWatching;
