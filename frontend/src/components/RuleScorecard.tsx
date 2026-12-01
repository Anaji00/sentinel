'use client';

/** Where each alert rule stands: how often it fired, whether prices have judged it, and which are due a review. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { barLabel } from '../lib/candles';
import { liftWords, STANDING_WORDS, type Scorecard } from '../lib/scorecard';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

export default function RuleScorecard() {
  const { data, error, mutate } = useSWR<Scorecard>('/portfolio/rule-scorecard', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const due = data?.rules.filter((r) => r.review_due).length ?? 0;
  return (
    <section aria-label="Rule scorecard" className="space-y-2 rounded-md border border-line bg-raised p-4 text-xs">
      <h2 className="text-sm font-bold text-ink">Alert rules: where each one stands</h2>
      <p className="max-w-prose text-ink-dim">
        &ldquo;Bigger moves&rdquo; compares the stock&apos;s move after the alert with its move after its own news. It says nothing about
        which way the price went, and nothing here shows a rule makes money.
      </p>
      {failedWithout(error, data) ? (
        <PanelError what="the rule scorecard" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={4} label="Loading the rule scorecard" />
      ) : (
        <>
          {due > 0 && <p className="text-caution">{due} rule(s) are due for review.</p>}
          <div className="max-h-[28rem] overflow-auto">
            <table className="w-full min-w-[40rem]">
              <thead>
                <tr className="text-micro text-ink-mute">
                  {['Rule', 'Type', 'Alerts, 30 days', 'Where it stands', 'Next day', 'Five days', 'Review'].map((h) => (
                    <th key={h} scope="col" className="pr-3 text-left font-normal">{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data.rules.map((r) => (
                  <tr key={r.name} className="border-t border-line align-top">
                    <th scope="row" className="py-1 pr-3 text-left font-normal text-ink">{r.name}</th>
                    <td className="py-1 pr-3 text-ink-dim">{r.kind}</td>
                    <td className="py-1 pr-3 font-mono text-ink">{r.alerts_30d}</td>
                    <td className="py-1 pr-3 text-ink-dim">{STANDING_WORDS[r.standing]}</td>
                    <td className="py-1 pr-3 font-mono text-ink-dim">{liftWords(r.next_day)}</td>
                    <td className="py-1 pr-3 font-mono text-ink-dim">{liftWords(r.five_days)}</td>
                    <td className={`py-1 font-mono ${r.review_due ? 'text-caution' : 'text-ink-mute'}`}>{r.review ? day(r.review) : ''}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="text-micro text-ink-mute">In brackets: alerts graded. Prices last graded {data.graded_on ? day(data.graded_on) : 'never'}.</p>
        </>
      )}
    </section>
  );
}
