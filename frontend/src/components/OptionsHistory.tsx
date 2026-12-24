'use client';

/**
 * What options traders have been positioning for, day by day: puts traded per call against this stock's own usual range, and the
 * yearly swing priced into options near the current price. From /predictions/positioning/{ticker} (option_daily). Context only.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCompact, formatNumber, formatPercent } from '../lib/format';
import { normalizeIvPct } from '../lib/liveSeries';
import { daysOld } from '../lib/stockRecords';
import { linePath } from '../lib/story';
import SourceGaps from './SourceGaps';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

interface Daily {
  day: string;
  put_call_ratio: number | null;
  atm_iv: number | null;
  iv_skew?: number | null;
  cp_iv_spread?: number | null;
  call_volume?: number | null;
  put_volume?: number | null;
}

interface ShortInterestRow {
  settlement_date: string;
  short_qty: number | null;
  days_to_cover?: number | null;
  change_pct?: number | null;
}

const W = 300;
const H = 56;
const PAD = 6;

/** The middle half of the values that exist (25th to 75th percentile); null with fewer than eight. */
export function usualBand(values: (number | null)[]): { lo: number; hi: number } | null {
  const v = values
    .filter((x): x is number => x != null && Number.isFinite(x))
    .sort((a, b) => a - b);
  if (v.length < 8) return null;
  const q = (p: number) => v[Math.min(v.length - 1, Math.floor(p * (v.length - 1)))];
  return { lo: q(0.25), hi: q(0.75) };
}

/** The row with volumes that is newest: a row written before the session holds only implied volatility. */
export function latestTraded(rows: Daily[]): Daily | null {
  return [...rows].reverse().find((r) => r.put_call_ratio != null) ?? null;
}

function Line({
  values,
  tone,
  band,
}: {
  values: (number | null)[];
  tone: string;
  band?: { lo: number; hi: number } | null;
}) {
  const present = values.filter((x): x is number => x != null && Number.isFinite(x));
  const lo = Math.min(...present);
  const hi = Math.max(...present);
  const y = (v: number) => PAD + (H - PAD * 2) * (1 - (v - lo) / (hi - lo || 1));
  const path = linePath(values, W, H, PAD, true);
  if (!path) return <p className="text-micro text-ink-mute">Too few days stored to draw.</p>;
  return (
    <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className="h-14 w-full" aria-hidden>
      {band && (
        <rect
          x={0}
          width={W}
          y={y(band.hi)}
          height={Math.max(1, y(band.lo) - y(band.hi))}
          className="fill-ink-mute/15"
        />
      )}
      <path
        d={path}
        fill="none"
        stroke="currentColor"
        strokeWidth={1.5}
        vectorEffect="non-scaling-stroke"
        className={tone}
      />
    </svg>
  );
}

export function OptionsHistoryView({
  rows,
  shortInterest = [],
  now,
}: {
  rows: Daily[];
  shortInterest?: ShortInterestRow[];
  now: Date;
}) {
  const ordered = [...rows].sort((a, b) => a.day.localeCompare(b.day));
  const pcr = ordered.map((r) => r.put_call_ratio);
  const iv = ordered.map((r) => normalizeIvPct(r.atm_iv));
  const skew = ordered.map((r) => r.cp_iv_spread ?? r.iv_skew ?? null);
  const hasSkew = skew.filter((v) => v != null).length >= 2;
  const band = usualBand(pcr);
  const last = latestTraded(ordered);
  const age = last ? daysOld(last.day, now) : null;
  const ivLast = [...iv].reverse().find((v) => v != null) ?? null;
  const skewLast = [...skew].reverse().find((v) => v != null) ?? null;
  const shorts = [...shortInterest].sort((a, b) => a.settlement_date.localeCompare(b.settlement_date));
  const shortQty = shorts.map((s) => s.short_qty);
  const lastShort = shorts.length > 0 ? shorts[shorts.length - 1] : null;
  const tilt =
    last?.put_call_ratio == null || !band
      ? null
      : last.put_call_ratio > band.hi
        ? 'more puts than usual'
        : last.put_call_ratio < band.lo
          ? 'more calls than usual'
          : 'within usual range';
  return (
    <div className="space-y-3">
      <div className="space-y-1">
        <div className="flex items-baseline justify-between gap-2 text-xs">
          <span className="text-ink-dim">Put / Call ratio</span>
          <span className="font-mono text-ink">
            {last?.put_call_ratio == null
              ? ABSENT
              : formatNumber(last.put_call_ratio, { decimals: 2 })}
            {last?.call_volume != null && last?.put_volume != null && (
              <span className="ml-2 text-micro text-ink-mute">
                {formatCompact(last.call_volume, { decimals: 0 })}C / {formatCompact(last.put_volume, { decimals: 0 })}P
              </span>
            )}
            {tilt && (
              <span
                className={
                  tilt.startsWith('more puts')
                    ? 'ml-2 text-negative'
                    : tilt.startsWith('more calls')
                      ? 'ml-2 text-positive'
                      : 'ml-2 text-ink-mute'
                }
              >
                {tilt}
              </span>
            )}
          </span>
        </div>
        <Line values={pcr} tone="text-caution" band={band} />
      </div>
      <div className="space-y-1">
        <div className="flex items-baseline justify-between gap-2 text-xs">
          <span className="text-ink-dim">ATM Implied Volatility (annualized)</span>
          <span className="font-mono text-ink">
            {ivLast == null ? ABSENT : formatPercent(ivLast, { decimals: 1 })}
          </span>
        </div>
        <Line values={iv} tone="text-accent" />
      </div>
      {hasSkew && (
        <div className="space-y-1">
          <div className="flex items-baseline justify-between gap-2 text-xs">
            <span className="text-ink-dim">Call–Put IV Skew</span>
            <span className="font-mono text-ink">
              {skewLast == null ? ABSENT : formatNumber(skewLast, { decimals: 3, signed: true })}
            </span>
          </div>
          <Line values={skew} tone="text-info" />
        </div>
      )}
      {shorts.length >= 2 && (
        <div className="space-y-1 border-t border-line/60 pt-2">
          <div className="flex items-baseline justify-between gap-2 text-xs">
            <span className="text-ink-dim">FINRA Short Interest ({shorts.length} settlements)</span>
            <span className="font-mono text-ink">
              {lastShort?.short_qty != null ? `${formatCompact(lastShort.short_qty)} sh` : ABSENT}
              {lastShort?.days_to_cover != null && (
                <span className="ml-2 text-micro text-ink-mute">
                  {formatNumber(lastShort.days_to_cover, { decimals: 1 })}d cover
                </span>
              )}
              {lastShort?.change_pct != null && (
                <span className={`ml-2 text-micro ${lastShort.change_pct > 0 ? 'text-negative' : 'text-positive'}`}>
                  {formatPercent(lastShort.change_pct, { decimals: 1, signed: true })}
                </span>
              )}
            </span>
          </div>
          <Line values={shortQty} tone="text-negative" />
        </div>
      )}
      <p className="text-micro text-ink-mute">
        {ordered.length} option days{last ? ` · last traded ${last.day}` : ''}
        {age != null && age > 5 ? ` (${age} days old)` : ''}
        {lastShort ? ` · FINRA short date ${lastShort.settlement_date}` : ''}. Shaded band = IQR (25th–75th pct).
      </p>
    </div>
  );
}

export function OptionsHistory({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<{ daily: Daily[]; short_interest?: ShortInterestRow[] }>(
    `/predictions/positioning/${encodeURIComponent(ticker)}?days=90`,
    fetcher,
    {
      refreshInterval: POLL.rare,
    },
  );
  const [now] = React.useState(() => new Date());
  return (
    <section
      aria-label="Options positioning over time"
      className="space-y-2 rounded-md border border-line bg-raised p-4"
    >
      <h2 className="text-head font-semibold text-ink">Options &amp; Short Positioning</h2>
      {failedWithout(error, data) ? (
        <PanelError inline what="the options history" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={3} />
      ) : data.daily.length === 0 && (data.short_interest?.length ?? 0) === 0 ? (
        <p className="text-xs text-ink-mute">No options or short-interest history stored for {ticker}.</p>
      ) : (
        <OptionsHistoryView rows={data.daily} shortInterest={data.short_interest} now={now} />
      )}
      <SourceGaps section="options" />
    </section>
  );
}

export default OptionsHistory;
