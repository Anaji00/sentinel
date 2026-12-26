'use client';

/** How much of the practice account's result the market explains, and how uncertain what is left is. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { barLabel } from '../lib/candles';
import { failedWithout } from '../lib/dataHealth';
import { marketPartWords, type TradeRecord } from '../lib/tradeRecord';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

/** The range as a bar on a scale that always shows zero, with the estimate as a dot. */
function RangeLine({ low, high, at }: { low: number; high: number; at: number }) {
  const from = Math.min(low, 0);
  const to = Math.max(high, 0);
  const pad = (to - from || 1) * 0.08;
  const x = (v: number) => `${((v - from + pad) / (to - from + 2 * pad)) * 100}%`;
  return (
    <svg role="img" aria-label="The rest of the result as a dot, with the range it could fall in and a line at zero" className="block h-14 w-full max-w-xl overflow-visible">
      <line x1={x(low)} x2={x(high)} y1={16} y2={16} strokeWidth={6} className="stroke-tide" />
      <line x1={x(0)} x2={x(0)} y1={0} y2={32} strokeWidth={1.5} className="stroke-ink" />
      <circle cx={x(at)} cy={16} r={8} className="fill-accent" />
      <text x={x(0)} y={50} textAnchor="middle" fontSize={14} className="fill-ink-dim">
        zero
      </text>
    </svg>
  );
}

export default function MarketPart() {
  const { data, error, mutate } = useSWR<TradeRecord>('/predictions/trade-record', fetcher, { refreshInterval: POLL.slow });
  const part = data?.market_part;
  // A gateway from before this figure existed says nothing about it.
  if (data && part === undefined) return null;
  return (
    <section aria-label="How much came from the market" className="space-y-3 border-t border-line pt-4">
      <h2 className="title-3 text-ink">How much came from the market</h2>
      {failedWithout(error, data) || part === null ? (
        <PanelError what="the market's part of the result" onRetry={() => void mutate()} />
      ) : !part ? (
        <LoadingLines lines={2} label="Loading the market's part of the result" />
      ) : (
        <>
          <p className="max-w-[44em] text-lg leading-snug text-ink">{marketPartWords(part)}</p>
          {part.status === 'ok' && (
            <>
              <RangeLine low={part.rest_low_pct} high={part.rest_high_pct} at={part.rest_pct} />
              <p className="max-w-prose text-sm text-ink-dim">
                {`${day(part.first_day)} to ${day(part.last_day)}, ${part.moves} moves compared with SPY, an S&P 500 fund. Dividends SPY paid are not added, so the market's part can be slightly off.`}
              </p>
            </>
          )}
        </>
      )}
    </section>
  );
}
