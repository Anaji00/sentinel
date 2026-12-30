'use client';

/**
 * Short-Squeeze & Settlement-Stress Cockpit:
 * Joins SEC Fails-to-Deliver (FTDs), Nasdaq/NYSE Reg SHO threshold status,
 * IBKR stock-loan borrow fee and share availability, FINRA off-exchange short
 * and short-exempt volume ratios, and retail attention buzz.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCompact, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import { Badge } from './ui/Badge';
import { POLL } from './ui/DataProvider';
import { InlineSpark } from './ui/InlineSpark';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export interface SqueezeResponse {
  ticker: string;
  cusips: string[];
  reg_sho: {
    on_list_recent: boolean;
    days_in_window: number;
    latest_date: string | null;
    exchange: string | null;
    security_name: string | null;
  };
  latest_ftd: {
    settle_day: string | null;
    cusip: string | null;
    quantity: number;
    price: number | null;
    notional_usd: number | null;
  } | null;
  max_ftd_quantity: number | null;
  ftds: Array<{
    settle_day: string | null;
    cusip: string | null;
    quantity: number;
    price: number | null;
    notional_usd: number | null;
  }>;
  latest_borrow: {
    day: string | null;
    fee_rate: number | null;
    rebate_rate: number | null;
    available: number | null;
  } | null;
  borrow_history: Array<{
    day: string | null;
    fee_rate: number | null;
    rebate_rate: number | null;
    available: number | null;
  }>;
  latest_short_volume: {
    day: string | null;
    short_volume: number | null;
    exempt_volume: number | null;
    total_volume: number | null;
    short_ratio: number | null;
    exempt_ratio: number | null;
  } | null;
  short_volume_history: Array<{
    day: string | null;
    short_volume: number | null;
    exempt_volume: number | null;
    total_volume: number | null;
    short_ratio: number | null;
    exempt_ratio: number | null;
  }>;
  retail_attention: Array<{
    day: string | null;
    source: string;
    mentions: number | null;
    rank: number | null;
    upvotes: number | null;
    sentiment: number | null;
    bullish_pct: number | null;
  }>;
  unavailable: string[];
}

export function ShortSqueezeView({ data }: { data: SqueezeResponse }) {
  const ftdSeries = [...data.ftds].reverse().map((r) => r.quantity);
  const feeSeries = [...data.borrow_history]
    .reverse()
    .map((r) => r.fee_rate)
    .filter((v): v is number => v != null);

  const hasAny =
    data.reg_sho.on_list_recent ||
    data.latest_ftd != null ||
    data.latest_borrow != null ||
    data.latest_short_volume != null ||
    data.retail_attention.length > 0;

  const shortRatio = data.latest_short_volume?.short_ratio ?? null;
  const exemptRatio = data.latest_short_volume?.exempt_ratio ?? null;
  const shortBarWidth = shortRatio != null ? Math.min(100, Math.max(0, Math.round(shortRatio * 100))) : 0;
  const exemptBarWidth = exemptRatio != null ? Math.min(100, Math.max(0, Math.round(exemptRatio * 100))) : 0;

  return (
    <section
      aria-label={`Short-squeeze and settlement stress for ${data.ticker}`}
      className="rounded-md border border-line bg-raised p-4 space-y-4"
    >
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h3 className="text-head font-bold leading-tight text-ink">Short-squeeze and settlement stress</h3>
          <p className="text-xs text-ink-dim">
            SEC fails-to-deliver, Reg SHO threshold status, IBKR borrow fee, FINRA short-exempt share, and retail buzz.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          {data.reg_sho.on_list_recent ? (
            <Badge variant="anomaly">
              Reg SHO threshold ({data.reg_sho.days_in_window}d{data.reg_sho.exchange ? ` · ${data.reg_sho.exchange}` : ''})
            </Badge>
          ) : (
            <Badge variant="neutral">Not on Reg SHO (90d)</Badge>
          )}
          {data.unavailable.length > 0 && (
            <Badge variant="warning">Partial ({data.unavailable.length} unavailable)</Badge>
          )}
        </div>
      </div>

      {!hasAny ? (
        <p className="text-xs text-ink-mute">
          No borrow rate, FINRA short volume, fails-to-deliver, or retail buzz records are stored for {data.ticker} yet.
        </p>
      ) : (
        <>
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <div className="rounded-lg border border-line bg-inset p-3 space-y-1">
              <div className="text-xs text-ink-dim">Borrow fee (IBKR)</div>
              <div className="flex items-center justify-between gap-2">
                <span className="font-mono text-base font-bold text-ink tabular-nums">
                  {data.latest_borrow?.fee_rate != null
                    ? formatPercent(data.latest_borrow.fee_rate, { decimals: 2 })
                    : ABSENT}
                </span>
                {feeSeries.length >= 2 && <InlineSpark closes={feeSeries} w={60} h={18} />}
              </div>
              <div className="text-xs text-ink-mute">
                {data.latest_borrow?.available != null
                  ? `${formatCompact(data.latest_borrow.available)} shares available`
                  : 'Availability not stored'}
              </div>
            </div>

            <div className="rounded-lg border border-line bg-inset p-3 space-y-1">
              <div className="text-xs text-ink-dim">Latest fails-to-deliver</div>
              <div className="flex items-center justify-between gap-2">
                <span className="font-mono text-base font-bold text-ink tabular-nums">
                  {data.latest_ftd ? `${formatCompact(data.latest_ftd.quantity)} sh` : ABSENT}
                </span>
                {ftdSeries.length >= 2 && <InlineSpark closes={ftdSeries} w={60} h={18} />}
              </div>
              <div className="text-xs text-ink-mute">
                {data.latest_ftd?.notional_usd != null
                  ? `${formatCurrency(data.latest_ftd.notional_usd)} on ${data.latest_ftd.settle_day}`
                  : data.latest_ftd?.settle_day
                    ? `Settled ${data.latest_ftd.settle_day}`
                    : 'No recent FTD print'}
              </div>
            </div>

            <div className="rounded-lg border border-line bg-inset p-3 space-y-1.5">
              <div className="text-xs text-ink-dim">FINRA short volume</div>
              <div className="font-mono text-base font-bold text-ink tabular-nums">
                {shortRatio != null ? formatPercent(shortRatio, { from: 'ratio', decimals: 1 }) : ABSENT}
              </div>
              <div className="h-2 w-full overflow-hidden rounded-full bg-overlay">
                <div className="h-full bg-accent" style={{ width: `${shortBarWidth}%` }} />
              </div>
              <div className="flex justify-between text-xs text-ink-mute tabular-nums">
                <span>
                  Exempt:{' '}
                  {exemptRatio != null ? formatPercent(exemptRatio, { from: 'ratio', decimals: 2 }) : ABSENT}
                </span>
                <span>{data.latest_short_volume?.day ?? ABSENT}</span>
              </div>
              {exemptBarWidth > 0 && (
                <div className="h-1 w-full overflow-hidden rounded-full bg-overlay">
                  <div className="h-full bg-caution" style={{ width: `${exemptBarWidth}%` }} />
                </div>
              )}
            </div>

            <div className="rounded-lg border border-line bg-inset p-3 space-y-1">
              <div className="text-xs text-ink-dim">Retail attention</div>
              {data.retail_attention[0] ? (
                <>
                  <div className="font-mono text-base font-bold text-ink tabular-nums">
                    {data.retail_attention[0].mentions != null
                      ? `${data.retail_attention[0].mentions >= 1000 ? formatCompact(data.retail_attention[0].mentions) : formatNumber(data.retail_attention[0].mentions, { decimals: 0 })} mentions`
                      : data.retail_attention[0].sentiment != null
                        ? `Score ${formatNumber(data.retail_attention[0].sentiment, { decimals: 2 })}`
                        : ABSENT}
                  </div>
                  <div className="text-xs text-ink-mute">
                    {data.retail_attention[0].source}
                    {data.retail_attention[0].rank != null ? ` · Rank #${data.retail_attention[0].rank}` : ''}
                    {data.retail_attention[0].day ? ` · ${data.retail_attention[0].day}` : ''}
                  </div>
                </>
              ) : (
                <div className="text-xs text-ink-mute">No recent retail buzz logged.</div>
              )}
            </div>
          </div>

          {data.ftds.length > 0 && (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-line text-ink-dim">
                    <th className="py-1.5 pr-3 font-semibold">Settle day</th>
                    <th className="py-1.5 pr-3 font-semibold">CUSIP</th>
                    <th className="py-1.5 pr-3 text-right font-semibold">Failed shares</th>
                    <th className="py-1.5 text-right font-semibold">Notional value</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-line/60 font-mono tabular-nums">
                  {data.ftds.slice(0, 6).map((row, idx) => (
                    <tr key={`${row.settle_day ?? ''}-${row.cusip ?? ''}-${idx}`}>
                      <td className="py-1.5 pr-3 text-ink-dim">{row.settle_day ?? ABSENT}</td>
                      <td className="py-1.5 pr-3 text-ink-mute">{row.cusip ?? ABSENT}</td>
                      <td className="py-1.5 pr-3 text-right text-ink">{formatNumber(row.quantity, { decimals: 0 })}</td>
                      <td className="py-1.5 text-right text-ink">
                        {row.notional_usd != null ? formatCurrency(row.notional_usd) : ABSENT}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </section>
  );
}

export function ShortSqueezeCockpit({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<SqueezeResponse>(
    `/stocks/${encodeURIComponent(ticker)}/squeeze`,
    fetcher,
    { refreshInterval: POLL.rare },
  );

  if (failedWithout(error, data)) {
    return <PanelError inline what="the short-squeeze metrics" onRetry={() => void mutate()} />;
  }
  if (!data) {
    return <LoadingLines lines={3} label={`Loading short-squeeze metrics for ${ticker}`} />;
  }
  return <ShortSqueezeView data={data} />;
}

export default ShortSqueezeCockpit;
