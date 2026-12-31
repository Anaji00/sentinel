'use client';

/**
 * What the traded paper book holds: names on each side, how many of them were measured, its exposure to the stock
 * market itself, and the sectors it leans on. The book's published Sharpe includes some of that market exposure, so the
 * panel says so beside it. Averages always show how many names stand behind them.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { barLabel } from '../lib/candles';
import { netBetaWords, sectorWords, sideWords, type B1Exposure as B1 } from '../lib/b1';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

function SectorDivergence({ long, short }: { long: [string, number][]; short: [string, number][] }) {
  const bySector = new Map<string, { long: number; short: number }>();
  for (const [sec, count] of long) {
    bySector.set(sec, { long: count, short: bySector.get(sec)?.short ?? 0 });
  }
  for (const [sec, count] of short) {
    bySector.set(sec, { long: bySector.get(sec)?.long ?? 0, short: count });
  }
  const rows = [...bySector.entries()]
    .map(([sector, counts]) => ({ sector, ...counts }))
    .sort((a, b) => Math.max(b.long, b.short) - Math.max(a.long, a.short) || a.sector.localeCompare(b.sector))
    .slice(0, 6);
  if (rows.length === 0) return null;
  const maxSide = Math.max(1, ...rows.map((r) => Math.max(r.long, r.short)));
  return (
    <div className="max-w-xl space-y-1.5 pt-1" aria-label="Long and short sector counts">
      <div className="grid grid-cols-[minmax(0,10rem)_2rem_minmax(6rem,1fr)_2rem] items-center gap-2 text-micro text-ink-mute">
        <span>Sector</span>
        <span className="text-right text-negative">Short</span>
        <span className="text-center">0</span>
        <span className="text-positive">Long</span>
      </div>
      {rows.map((r) => {
        const shortPct = (r.short / maxSide) * 50;
        const longPct = (r.long / maxSide) * 50;
        return (
          <div key={r.sector} className="grid grid-cols-[minmax(0,10rem)_2rem_minmax(6rem,1fr)_2rem] items-center gap-2 text-micro">
            <span className="truncate text-ink-dim">{r.sector}</span>
            <span className="text-right font-mono tabular-nums text-negative">{r.short > 0 ? r.short : ''}</span>
            <div className="relative h-2 rounded-full bg-inset overflow-hidden" aria-hidden="true">
              <div className="absolute inset-y-0 left-1/2 w-px bg-line-strong" />
              {r.short > 0 && (
                <div
                  className="absolute inset-y-0 rounded-l-sm bg-negative/75"
                  style={{ left: `${50 - shortPct}%`, width: `${shortPct}%` }}
                />
              )}
              {r.long > 0 && (
                <div
                  className="absolute inset-y-0 rounded-r-sm bg-positive/75"
                  style={{ left: '50%', width: `${longPct}%` }}
                />
              )}
            </div>
            <span className="font-mono tabular-nums text-positive">{r.long > 0 ? r.long : ''}</span>
          </div>
        );
      })}
    </div>
  );
}

export default function B1Exposure() {
  const { data, error, mutate } = useSWR<B1>('/portfolio/b1-exposure', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const net = netBetaWords(data?.net_beta);
  return (
    <section aria-label="What the traded book holds" className="space-y-2 border-t border-line pt-4 text-xs">
      <h2 className="title-3 text-ink">What the practice account holds</h2>
      {failedWithout(error, data) ? (
        <PanelError what="the book's make-up" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={3} label="Loading the book's make-up" />
      ) : (
        <>
          <p className="text-ink-dim">{sideWords('Bought', data.long)}</p>
          <p className="text-ink-dim">{sideWords('Bet against', data.short)}</p>
          {net && (
            <p className="text-ink">
              Exposure to the stock market itself: <span className="font-mono">{net}</span>. The book&apos;s published Sharpe estimate includes some of this, so it is not pure stock-picking skill.
            </p>
          )}
          {(data.top_sectors.long.length > 0 || data.top_sectors.short.length > 0) && (
            <>
              <SectorDivergence long={data.top_sectors.long} short={data.top_sectors.short} />
              <p className="text-ink-dim">
                Biggest sectors, bought: {sectorWords(data.top_sectors.long) || 'none'}. Bet against: {sectorWords(data.top_sectors.short) || 'none'}.
              </p>
            </>
          )}
          <p className="text-micro text-ink-mute">
            {data.rebalanced_on ? `Rebuilt on ${day(data.rebalanced_on)}. ` : ''}Estimates from how the stocks have moved before, not forecasts.
          </p>
        </>
      )}
    </section>
  );
}
