'use client';

/** The practice account since it went to 100% buys and 40% shorts, beside a benchmark that carries about the same market risk. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { signedPct } from '../lib/aiBook';
import { yardstickNote, type Yardstick as Y } from '../lib/scorecard';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function ReturnBar({ label, value, maxAbs, accent = false }: { label: string; value: number | null; maxAbs: number; accent?: boolean }) {
  const num = value != null && Number.isFinite(value) ? value : null;
  const pctWidth = num != null ? Math.min(50, (Math.abs(num) / Math.max(0.005, maxAbs)) * 50) : 0;
  const fill =
    num == null
      ? 'bg-line'
      : accent
        ? 'bg-accent'
        : num >= 0
          ? 'bg-positive/75'
          : 'bg-negative/75';
  const tone = num == null ? 'text-ink-mute' : num > 0 ? 'text-positive' : num < 0 ? 'text-negative' : 'text-ink';
  return (
    <div className="grid grid-cols-[minmax(0,13rem)_minmax(6rem,1fr)_4.5rem] items-center gap-3 text-xs">
      <span className="truncate text-ink-dim">{label}</span>
      <div className="relative h-2.5 rounded-full bg-inset overflow-hidden" aria-hidden="true">
        <div className="absolute inset-y-0 left-1/2 w-px bg-line-strong" />
        {num != null && pctWidth > 0 && (
          <div
            className={`absolute inset-y-0 rounded-sm ${fill}`}
            style={num >= 0 ? { left: '50%', width: `${pctWidth}%` } : { left: `${50 - pctWidth}%`, width: `${pctWidth}%` }}
          />
        )}
      </div>
      <span className={`text-right font-mono tabular-nums font-semibold ${tone}`}>{signedPct(num)}</span>
    </div>
  );
}

export default function Yardstick() {
  const { data, error, mutate } = useSWR<Y>('/portfolio/yardstick', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const barValues = data
    ? [data.account, data.matched, data.replay_matched, data.spy].filter((v): v is number => v != null && Number.isFinite(v))
    : [];
  const maxAbs = Math.max(0.01, ...barValues.map((v) => Math.abs(v)));
  return (
    <section aria-label="Fair yardstick" className="space-y-2 border-t border-line pt-4 text-xs">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="title-3 text-ink">Against a fair yardstick</h2>
        {data?.since && (
          <span className="font-mono text-micro text-ink-mute">
            Since {data.since}
            {data.last_day ? ` -> ${data.last_day}` : ''}
          </span>
        )}
      </div>
      <p className="max-w-prose text-ink-dim">
        With more bought than bet against, the account rises and falls with the market. A fair comparison holds about as much of the
        market. Only what the account makes above that line is down to which stocks it picked, or luck.
      </p>
      {failedWithout(error, data) ? (
        <PanelError what="the yardstick" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={3} label="Loading the yardstick" />
      ) : (
        <>
          <p className="text-ink">{yardstickNote(data)}</p>
          {data.sessions > 0 && (
            <div className="space-y-3 pt-1">
              <div className="max-w-xl space-y-2" aria-label="Comparative return bars anchored at zero">
                <ReturnBar label="Practice account" value={data.account} maxAbs={maxAbs} accent />
                <ReturnBar label={`S&P 500 held at ${Math.round(data.net_size * 100)}%`} value={data.matched} maxAbs={maxAbs} />
                <ReturnBar label={`S&P 500 held at ${Math.round(data.replay_beta * 100)}% (replay beta)`} value={data.replay_matched} maxAbs={maxAbs} />
                <ReturnBar label="S&P 500 in full" value={data.spy} maxAbs={maxAbs} />
              </div>
              <dl className="flex flex-wrap gap-x-6 gap-y-1 border-t border-line/60 pt-2">
                <div className="flex items-baseline gap-2">
                  <dt className="text-ink-dim">Above {Math.round(data.net_size * 100)}% S&amp;P 500</dt>
                  <dd className={`font-mono font-semibold tabular-nums ${(data.over_matched ?? 0) > 0 ? 'text-positive' : (data.over_matched ?? 0) < 0 ? 'text-negative' : 'text-ink'}`}>
                    {signedPct(data.over_matched)}
                  </dd>
                </div>
                <div className="flex items-baseline gap-2">
                  <dt className="text-ink-dim">Above replay-beta S&amp;P 500</dt>
                  <dd className={`font-mono font-semibold tabular-nums ${(data.over_replay_matched ?? 0) > 0 ? 'text-positive' : (data.over_replay_matched ?? 0) < 0 ? 'text-negative' : 'text-ink'}`}>
                    {signedPct(data.over_replay_matched)}
                  </dd>
                </div>
              </dl>
            </div>
          )}
          {(data.beta_sessions ?? 0) > 0 && (
            <div className="space-y-1">
              <h3 className="text-head font-bold leading-tight text-ink">Against the market risk it was expected to carry</h3>
              <dl className="grid grid-cols-[auto_auto] justify-start gap-x-6 gap-y-1">
                <dt className="text-ink-dim">Practice account, same {data.beta_sessions} day(s)</dt>
                <dd className="font-mono text-ink">{signedPct(data.beta_account ?? null)}</dd>
                <dt className="text-ink-dim">
                  S&amp;P 500 times the expected beta{data.expected_beta == null ? '' : ` (latest ${data.expected_beta.toFixed(2)})`}
                </dt>
                <dd className="font-mono text-ink">{signedPct(data.beta_matched ?? null)}</dd>
                <dt className="text-ink-dim">Account above that line</dt>
                <dd className="font-mono text-ink">{signedPct(data.over_beta_matched ?? null)}</dd>
              </dl>
              {(data.beta_missing ?? 0) > 0 && <p className="text-micro text-ink-mute">{data.beta_missing} day(s) have no expected beta and are left out of these three.</p>}
            </div>
          )}
          <p className="text-micro text-ink-mute">
            Measured from {data.since} (first day at the new sizes). Dividends and borrowing costs are left out of both sides.
            {(data.spy_approximate ?? 0) > 0 ? ` ${data.spy_approximate} of these days use an approximate S&P 500 reading.` : ''}
            {data.skipped > 0 ? ` ${data.skipped} day(s) with a missing figure are folded into the next one.` : ''}
          </p>
        </>
      )}
    </section>
  );
}
