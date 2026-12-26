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

export default function Yardstick() {
  const { data, error, mutate } = useSWR<Y>('/portfolio/yardstick', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  return (
    <section aria-label="Fair yardstick" className="space-y-2 border-t border-line pt-4 text-xs">
      <h2 className="title-3 text-ink">Against a fair yardstick</h2>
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
            <dl className="grid grid-cols-[auto_auto] justify-start gap-x-6 gap-y-1">
              <dt className="text-ink-dim">Practice account</dt>
              <dd className="font-mono text-ink">{signedPct(data.account)}</dd>
              <dt className="text-ink-dim">S&amp;P 500 held at {Math.round(data.net_size * 100)}%</dt>
              <dd className="font-mono text-ink">{signedPct(data.matched)}</dd>
              <dt className="text-ink-dim">S&amp;P 500 held at {Math.round(data.replay_beta * 100)}% (what the past test suggests)</dt>
              <dd className="font-mono text-ink">{signedPct(data.replay_matched)}</dd>
              <dt className="text-ink-dim">Account above the first line</dt>
              <dd className="font-mono text-ink">{signedPct(data.over_matched)}</dd>
              <dt className="text-ink-dim">Account above the second line</dt>
              <dd className="font-mono text-ink">{signedPct(data.over_replay_matched)}</dd>
              <dt className="text-ink-dim">S&amp;P 500 in full</dt>
              <dd className="font-mono text-ink-dim">{signedPct(data.spy)}</dd>
            </dl>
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
            Since the first day at the new sizes. Dividends and borrowing costs are left out of both sides.
            {(data.spy_approximate ?? 0) > 0 ? ` ${data.spy_approximate} of these days use an approximate S&P 500 reading.` : ''}
            {data.skipped > 0 ? ` ${data.skipped} day(s) with a missing figure are folded into the next one.` : ''}
          </p>
        </>
      )}
    </section>
  );
}
