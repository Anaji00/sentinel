'use client';

/**
 * The model portfolio's positions as actually taken in the paper brokerage
 * account (/predictions/auto-trade; services/agents/auto_trader.py): whether
 * the auto-trader is on, what the account holds, and the orders it sent.
 */

import { Fold } from './ui/Fold';
import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { ABSENT, formatAge, formatNumber } from '../lib/format';
import { POLL } from './ui/DataProvider';
import { LoadingLines } from './ui/Skeleton';
import { Updated } from './ui/Updated';
import { StockLink } from './StockDrawer';
import { orderCounts, orderStatusWords } from '../lib/trackWords';

interface AutoOrder {
  day: string;
  symbol: string;
  side: string;
  qty: number;
  reason: string;
  status: string;
  error: string | null;
  submitted_at: string;
}

interface AutoDay {
  day: string;
  sent: number;
  rejected: number;
}

interface AutoPosition {
  symbol: string;
  qty: number;
  market_value: number;
  unrealized_pl: number;
}

export interface AutoTrade {
  enabled: boolean;
  venue: string;
  account: { portfolio_value: number; cash: number; is_live: boolean } | null;
  positions_count?: number;
  long_value?: number;
  short_value?: number;
  unrealized_pl?: number;
  positions: AutoPosition[];
  orders: AutoOrder[];
  days: AutoDay[];
}

const usd = (x: number | null | undefined): string =>
  x != null ? `${x < 0 ? '−' : ''}$${formatNumber(Math.abs(x), { decimals: 0 })}` : ABSENT;

/** A figure inside a sentence. */
function Money({ children, tone }: { children: React.ReactNode; tone?: string }) {
  return <span className={`font-mono font-semibold tabular-nums ${tone ?? 'text-ink'}`}>{children}</span>;
}

/** The state of the auto-trader in one sentence. */
export function autoTradeLine(d: AutoTrade): string {
  if (!d.enabled) return 'Off: the model portfolio is valued on paper only, and no orders are sent.';
  const last = d.days[0];
  if (!last) return 'On: it places the first orders a few minutes after the next market open.';
  return `On: last traded ${last.day}, ${last.sent} order${last.sent === 1 ? '' : 's'} sent${
    last.rejected ? `, ${last.rejected} refused by the broker` : ''
  }.`;
}

export default function AutoTradePanel() {
  const { data, error } = useSWR<AutoTrade>('/predictions/auto-trade', fetcher, { refreshInterval: POLL.slow });
  return (
    <section className="bg-raised border border-line rounded-md p-4 space-y-3 text-xs">
      <div className="flex flex-wrap items-baseline gap-2">
        <h2 className="font-bold text-ink text-sm">Positions taken automatically</h2>
        <Updated source="/predictions/auto-trade" pollMs={60_000} />
        {data && (
          <span
            className={`px-2 py-0.5 rounded-full border text-micro font-semibold ${
              data.enabled ? 'border-positive/40 text-positive' : 'border-line text-ink-mute'
            }`}
          >
            {data.enabled ? 'On' : 'Off'} · {data.venue}
            {data.account?.is_live ? ' · REAL MONEY' : ''}
          </span>
        )}
      </div>
      <Fold label="What it trades">
<p className="text-ink-dim">
        Only the model&apos;s strongest calls, traded in a paper brokerage account: half the money in the stocks it ranks
        in its 90th to 99th percentile, half betting against its bottom tenth, equal amounts each, rebuilt every month
        and no index fund. Paper account only. The best estimate for this book is a Sharpe near 0.4 across eight test
        calendars, with no edge beyond known factors shown.
      </p>
</Fold>
      <p role="note" className="text-xs text-ink-dim">Paper account only. That 0.4 is an estimate from past data, not a result.</p>
      <Fold label="Why it is not proof of skill">
        <p className="text-micro text-ink-mute">
        It assumes a flat borrowing cost for the stocks bet against
        (real fees were lower) and it includes some exposure to the stock market itself, so it is not proof of skill. The
        live paper record is a forward test and is far too short to judge: confirming a Sharpe of 0.4 would take roughly 17
        years of results. Real money would need the validation gate passed and 24 months of forward record, so the account&apos;s
        gain or loss against the S&amp;P 500 is not evidence that it works.
      </p>
      </Fold>
      {error ? (
        <p className="text-ink-mute">The auto-trader could not be read.</p>
      ) : !data ? (
        <LoadingLines />
      ) : (
        <>
          <p className="text-ink">{autoTradeLine(data)}</p>
          {orderCounts(data.orders).unconfirmed > 0 && (
            <p role="status" className="text-micro text-ink-dim">
              {orderCounts(data.orders).unconfirmed} order{orderCounts(data.orders).unconfirmed === 1 ? '' : 's'} not
              confirmed yet and being checked: the broker did not answer in time, so they may still be live.
            </p>
          )}
          {data.account && (
            <p className="text-sm leading-relaxed text-ink-dim">
              The paper account is worth <Money>{usd(data.account.portfolio_value)}</Money>, with <Money>{usd(data.account.cash)}</Money> in
              cash. It owns <Money>{usd(data.long_value)}</Money> of stock and is betting against <Money>{usd(data.short_value == null ? data.short_value : Math.abs(data.short_value))}</Money>. Open
              positions are{' '}
              <Money tone={data.unrealized_pl == null ? undefined : data.unrealized_pl < 0 ? 'text-negative' : 'text-positive'}>
                {usd(data.unrealized_pl)}
              </Money>{' '}
              in gain or loss.
            </p>
          )}
          {data.positions.length > 0 && (
            <Fold label={`Show the largest positions (${data.positions_count ?? data.positions.length} held)`}>
<table className="w-full">
              <thead className="text-ink-mute">
                <tr className="border-b border-line">
                  <th className="py-1 text-left">
                    Largest positions ({data.positions_count ?? data.positions.length} held)
                  </th>
                  <th className="text-right">Shares</th>
                  <th className="text-right">Worth</th>
                  <th className="text-right">Gain or loss</th>
                </tr>
              </thead>
              <tbody>
                {data.positions.slice(0, 10).map((p) => (
                  <tr key={p.symbol} className="border-b border-line/60">
                    <td className="py-0.5 text-ink">
                      <StockLink ticker={p.symbol} />
                    </td>
                    <td className="text-right font-mono">{formatNumber(p.qty, { decimals: p.qty % 1 ? 3 : 0 })}</td>
                    <td className="text-right font-mono">{usd(p.market_value)}</td>
                    <td className={`text-right font-mono ${p.unrealized_pl >= 0 ? 'text-positive' : 'text-negative'}`}>
                      {usd(p.unrealized_pl)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
</Fold>
          )}
          {data.orders.some((o) => o.status === 'unknown') && (
            <details className="text-micro text-ink-mute">
              <summary className="cursor-pointer">Orders not confirmed yet</summary>
              <ul className="mt-1 space-y-0.5">
                {data.orders
                  .filter((o) => o.status === 'unknown')
                  .slice(0, 15)
                  .map((o) => (
                    <li key={`${o.symbol}-${o.submitted_at}`}>
                      {o.symbol} {o.side} {formatNumber(o.qty, { decimals: 2 })}, {formatAge(o.submitted_at)} ago:{' '}
                      {orderStatusWords(o.status).text}
                    </li>
                  ))}
              </ul>
            </details>
          )}
          {data.orders.some((o) => o.status === 'rejected') && (
            <details className="text-micro text-ink-mute">
              <summary className="cursor-pointer">Orders the broker refused</summary>
              <ul className="mt-1 space-y-0.5">
                {data.orders
                  .filter((o) => o.status === 'rejected')
                  .slice(0, 15)
                  .map((o) => (
                    <li key={`${o.symbol}-${o.submitted_at}`}>
                      {o.symbol} {o.side} {formatNumber(o.qty, { decimals: 2 })}, {formatAge(o.submitted_at)} ago:{' '}
                      {o.error ?? 'no reason given'}
                    </li>
                  ))}
              </ul>
            </details>
          )}
        </>
      )}
    </section>
  );
}
