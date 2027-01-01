'use client';

/** The daily check of alerts against their sources: what an alert said beside what the stored source says (/radar/alert-check). */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { ClockTime } from './ui/ClockTime';
import { POLL } from './ui/DataProvider';

type Kind = 'side' | 'company' | 'date' | 'size';

export interface AlertCheckReport {
  read: boolean;
  days: {
    day: string;
    alerts_raised: number;
    alerts_read: number;
    alerts_settled: number;
    alerts_flagged: number;
    events_not_read: number;
    kinds: Record<Kind, { compared: number; wrong: number }>;
    unread: { kind: string; reworded: boolean; lines: number; alerts: number; example: string }[];
    checked_at: string;
  }[];
  flags: {
    kind: Kind;
    code: string;
    says: string;
    source: string;
    alerts: number;
    tier: number | null;
    rule_name: string | null;
    rules: number;
    newest_at: string;
    correlation_id: string;
  }[];
}

const KIND_WORDS: Record<Kind, string> = { side: 'Wrong side', company: 'Wrong company', date: 'Wrong date', size: 'Wrong size' };
const KINDS = Object.keys(KIND_WORDS) as Kind[];
const SHOWN = 20;

export function AlertCheck() {
  const [all, setAll] = React.useState(false);
  const { data, error } = useSWR<AlertCheckReport>('/radar/alert-check', fetcher, { refreshInterval: POLL.slow, revalidateOnFocus: false });
  if (!data && !error) return null;
  const last = data?.days[0];
  const flags = data?.flags ?? [];
  const reworded = last?.unread.filter((u) => u.reworded) ?? [];
  const uncovered = last?.unread.filter((u) => !u.reworded) ?? [];
  return (
    <section aria-label="Alerts against their sources" className="panel space-y-3 text-sm">
      <h2 className="title-3">Alerts against their sources</h2>
      {!data?.read ? (
        <p className="text-caution">Not read: the stored checks could not be opened.</p>
      ) : !last ? (
        <p className="text-ink-dim">No day has been checked yet. Each day is checked the next morning, after 11:00 UTC.</p>
      ) : (
        <>
          <p className="text-ink-dim">
            {last.day} (UTC): {last.alerts_flagged} of {last.alerts_settled} alerts differ from their source. {last.alerts_read} of {last.alerts_raised}{' '}
            alerts were read, and {last.alerts_read - last.alerts_settled} of those state nothing that can be compared. An alert with no flag is not
            proven right.
          </p>
          <ul className="flex flex-wrap gap-x-4 gap-y-1 text-ink-dim">
            {KINDS.map((k) => (
              <li key={k}>
                {KIND_WORDS[k]}: <span className="tabular-nums text-ink">{last.kinds[k]?.wrong ?? 0}</span> of {last.kinds[k]?.compared ?? 0} statements
              </li>
            ))}
          </ul>
          {reworded.length > 0 && (
            <div>
              <p className="text-caution">The check could not read these lines, because their wording has changed:</p>
              <ul className="text-ink-dim">
                {reworded.map((u) => (
                  <li key={u.kind} className="break-words">
                    {u.kind.replaceAll('_', ' ')}, {u.alerts} alert{u.alerts === 1 ? '' : 's'}, such as: {u.example}
                  </li>
                ))}
              </ul>
            </div>
          )}
          {uncovered.length > 0 && (
            <p className="text-ink-mute">
              Lines with no comparison yet, by alerts: {uncovered.map((u) => `${u.kind.replaceAll('_', ' ')} ${u.alerts}`).join(', ')}
            </p>
          )}
          {flags.length === 0 ? (
            <p className="text-ink-dim">No difference found.</p>
          ) : (
            <ul className="space-y-3">
              {(all ? flags : flags.slice(0, SHOWN)).map((f) => (
                <li key={`${f.code}-${f.correlation_id}-${f.says}`} className="border-t border-line pt-2">
                  <p className="text-ink-mute">
                    <span className="font-medium text-caution">{KIND_WORDS[f.kind] ?? f.kind}</span> · {f.rule_name ?? 'Alert'}
                    {f.rules > 1 && ` and ${f.rules - 1} more rule${f.rules > 2 ? 's' : ''}`} · {f.alerts} alert{f.alerts === 1 ? '' : 's'} ·{' '}
                    <ClockTime value={f.newest_at} withDate seconds={false} />
                  </p>
                  <div className="grid gap-x-4 gap-y-1 md:grid-cols-2">
                    <p className="break-words">
                      <span className="text-ink-mute">Alert: </span>
                      {f.says}
                    </p>
                    <p className="break-words">
                      <span className="text-ink-mute">Source: </span>
                      {f.source}
                    </p>
                  </div>
                </li>
              ))}
            </ul>
          )}
          {flags.length > SHOWN && (
            <button type="button" className="text-ink-dim underline" onClick={() => setAll(!all)}>
              {all ? 'Show fewer' : `Show all ${flags.length}`}
            </button>
          )}
          {data.days.length > 1 && (
            <p className="text-ink-mute">
              Alerts flagged on the days before, newest first:{' '}
              {data.days.slice(1).map((d) => `${d.day.slice(5)} ${d.alerts_flagged}/${d.alerts_settled}`).join(', ')}
            </p>
          )}
        </>
      )}
    </section>
  );
}

export default AlertCheck;
