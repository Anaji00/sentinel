'use client';

/** Where each alert rule stands: how often it fired, whether prices have judged it, and how far each trial is through its evidence. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { barLabel } from '../lib/candles';
import { liftWords, STANDING_WORDS, TRIAL_WORDS, trialEvidence, type Scorecard, type Trial } from '../lib/scorecard';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

const TONE: Partial<Record<Trial['status'], string>> = { failed: 'text-caution', too_rare: 'text-caution' };

function Trials({ trials }: { trials: Trial[] }) {
  return (
    <div className="space-y-2">
      <h3 className="font-bold text-ink">Rules on trial</h3>
      <p className="max-w-prose text-ink-dim">
        A trial is read once, when it has enough evidence from the code now running. It can fail at any time and pass only at the end. Passing
        does not mean a rule makes money, and nothing here switches a rule off.
      </p>
      <div className="max-h-[28rem] overflow-auto">
        <table className="w-full min-w-[44rem]">
          <thead>
            <tr className="text-micro text-ink-mute">
              {['Rule', 'Result', 'Evidence so far', 'Sessions', 'Alerts a session', 'Counted since'].map((h) => (
                <th key={h} scope="col" className="pr-3 text-left font-normal">{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {trials.map((t) => (
              <tr key={t.rule_id} className="border-t border-line align-top">
                <th scope="row" className="py-1 pr-3 text-left font-normal text-ink" title={`Right if: ${t.right_if}`}>{t.title}</th>
                <td className={`py-1 pr-3 ${TONE[t.status] ?? 'text-ink-dim'}`}>
                  {TRIAL_WORDS[t.status]}{t.why ? `: ${t.why}` : ''}
                  {t.failed_before && <span className="block text-ink-mute">An earlier version failed</span>}
                </td>
                <td className="py-1 pr-3 text-ink-dim">{trialEvidence(t)}</td>
                <td className="py-1 pr-3 font-mono text-ink-dim">{t.cap === null ? t.sessions : `${t.sessions} of ${t.cap}`}</td>
                <td className="py-1 pr-3 font-mono text-ink-dim">
                  {!t.load ? 'n/a' : `${t.load.median ?? '-'} (limit ${t.load.limit})`}
                </td>
                <td className="py-1 text-ink-dim">
                  <span className="font-mono">{day(t.counts_from)}</span>
                  {t.last_restart && <span className="block text-ink-mute">Restarted: {t.last_restart}</span>}
                  {t.unrecorded_change && <span className="block text-caution">The rule or a switch changed; the restart is not recorded</span>}
                  {t.unsettled && <span className="block text-caution">Restarted {t.restarts} times: decide whether to go on</span>}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export default function RuleScorecard() {
  const { data, error, mutate } = useSWR<Scorecard>('/portfolio/rule-scorecard', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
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
          <div className="max-h-[28rem] overflow-auto">
            <table className="w-full min-w-[40rem]">
              <thead>
                <tr className="text-micro text-ink-mute">
                  {['Rule', 'Type', 'Alerts, 30 days', 'Where it stands', 'Next day', 'Five days'].map((h) => (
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
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="text-micro text-ink-mute">In brackets: alerts graded. Prices last graded {data.graded_on ? day(data.graded_on) : 'never'}.</p>
          {data.trials === null && <p className="text-caution">The trials could not be read.</p>}
          {data.trials && <Trials trials={data.trials} />}
        </>
      )}
    </section>
  );
}
