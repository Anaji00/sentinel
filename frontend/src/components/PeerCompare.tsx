'use client';

/** The stock against the three that usually move with it over three months, every line starting at zero. */

import React, { useState } from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { barLabel, cleanBars, rangeRequest, type CandleResponse } from '../lib/candles';
import { breakSentence, rebase, type PeerChart } from '../lib/peers';
import { relatedKey, type RelatedStocks } from '../lib/related';
import { Button } from './ui/Button';
import { LoadingLines } from './ui/Skeleton';

const W = 900;
const H = 220;
const COLORS = ['var(--text-primary)', 'var(--accent)', 'var(--caution)', 'var(--civic)'];
const day = (d: string) => barLabel(`${d}T00:00:00Z`, '1d');

async function load(tickers: string[]) {
  const ask = rangeRequest('3M').ask;
  return Promise.all(
    tickers.map(async (t) => {
      try {
        const r = (await fetcher(`/radar/candles/${encodeURIComponent(t)}?range=${ask}&warmup=0`)) as CandleResponse;
        return { ticker: t, bars: cleanBars(r.candles) };
      } catch {
        return { ticker: t, bars: [] };
      }
    }),
  );
}

function Chart({ chart }: { chart: PeerChart }) {
  const [lit, setLit] = useState<string | null>(null);
  const all = chart.lines.flatMap((l) => l.values).filter((v): v is number => v != null);
  const lo = Math.min(0, ...all);
  const hi = Math.max(0, ...all);
  const y = (v: number) => H - 8 - ((v - lo) / (hi - lo || 1)) * (H - 16);
  const x = (i: number) => (i / Math.max(1, chart.days.length - 1)) * W;
  // A gap in a stock's bars breaks its line rather than being drawn across.
  const segments = (values: (number | null)[]) => {
    const out: string[] = [];
    let run: string[] = [];
    values.forEach((v, i) => {
      if (v == null) {
        if (run.length > 1) out.push(run.join(' '));
        run = [];
      } else run.push(`${x(i).toFixed(1)},${y(v).toFixed(1)}`);
    });
    if (run.length > 1) out.push(run.join(' '));
    return out;
  };
  return (
    <>
      <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" role="img" aria-label={breakSentence(chart) ?? 'Price lines'} className="h-52 w-full">
        <line x1="0" x2={W} y1={y(0)} y2={y(0)} stroke="var(--border-strong)" strokeDasharray="3 4" vectorEffect="non-scaling-stroke" />
        {chart.lines.map((l, i) =>
          segments(l.values).map((points, k) => (
            <polyline key={`${l.ticker}-${k}`} points={points} fill="none" stroke={COLORS[i % COLORS.length]} strokeWidth={i === 0 ? 2.5 : 1.5} strokeOpacity={lit && lit !== l.ticker ? 0.15 : i === 0 ? 1 : 0.75} vectorEffect="non-scaling-stroke" />
          )),
        )}
      </svg>
      <div className="flex justify-between font-mono text-micro text-ink-mute">
        <span>{day(chart.days[0])}</span>
        <span>{day(chart.days[chart.days.length - 1])}</span>
      </div>
      <div role="group" aria-label="Highlight one line" className="flex flex-wrap gap-1.5">
        {chart.lines.map((l, i) => {
          const last = [...l.values].reverse().find((v): v is number => v != null) ?? 0;
          return (
            <Button key={l.ticker} size="sm" pressed={lit === l.ticker} onClick={() => setLit(lit === l.ticker ? null : l.ticker)} className="rounded-full">
              <span aria-hidden className="mr-1.5 inline-block h-0.5 w-3 align-middle" style={{ background: COLORS[i % COLORS.length] }} />
              <span className="font-mono">
                {l.ticker} {last >= 0 ? '+' : '−'}
                {Math.abs(last).toFixed(1)}%
              </span>
            </Button>
          );
        })}
      </div>
    </>
  );
}

export function PeerCompare({ ticker }: { ticker: string }) {
  const related = useSWR<RelatedStocks>(relatedKey(ticker), fetcher, { revalidateOnFocus: false });
  const peers = (related.data?.moves_with ?? []).slice(0, 3).map((p) => p.ticker);
  const { data } = useSWR(peers.length ? ['peer-lines', ticker, ...peers] : null, () => load([ticker, ...peers]), { revalidateOnFocus: false });
  if (related.data && peers.length === 0) return null;
  const chart = data ? rebase(data) : null;
  return (
    <section aria-label={`${ticker} against its peers`} className="space-y-2 rounded-md border border-line bg-raised p-3">
      <h2 className="text-sm font-semibold text-ink">Against the stocks it usually moves with</h2>
      {!data ? (
        <LoadingLines lines={4} label="Lining up the peers" />
      ) : !chart || chart.lines.length < 2 ? (
        <p role="status" className="text-xs text-ink-mute">There are not enough stored prices to compare these.</p>
      ) : (
        <>
          <p className="text-sm text-ink">{breakSentence(chart)}</p>
          <Chart chart={chart} />
          <p className="text-micro text-ink-mute">Peers are the stocks whose past daily moves matched most closely. That is past behaviour and says nothing about what comes next.</p>
        </>
      )}
    </section>
  );
}

export default PeerCompare;
