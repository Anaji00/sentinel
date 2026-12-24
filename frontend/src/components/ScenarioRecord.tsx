'use client';

/** What became of each prediction in a scenario, one by one, and the evidence behind each of its statements. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { chanceWords, statementViews, statusWords, type ScenarioRecordResponse } from '../lib/scenarioRecord';
import { ClockTime } from './ui/ClockTime';
import { Fold } from './ui/Fold';

export function ScenarioRecordView({ data }: { data: ScenarioRecordResponse }) {
  const paths = (data.hypotheses ?? []).filter((h) => (h.predictions ?? []).length > 0);
  const statements = statementViews(data);
  const weak = statements.filter((v) => v.caution).length;
  const notes = data.notes ?? [];
  const later = data.later_alerts ?? [];
  return (
    <section aria-label="What became of the predictions" className="space-y-2 text-xs">
      <span className="block font-bold text-accent">What became of the predictions</span>
      {paths.length === 0 && notes.length === 0 && <p className="text-micro text-ink-mute">No checkable prediction was recorded for this scenario.</p>}
      {paths.map((h) => (
        <div key={h.index} className="space-y-1 rounded-sm border border-line bg-page p-2.5">
          <p className="font-semibold text-ink">{h.label ?? 'Possible outcome'}</p>
          <ul className="space-y-1.5">
            {(h.predictions ?? []).map((p) => (
              <li key={p.n} className="space-y-0.5">
                <p className="text-ink-dim">
                  {p.side === 'against' ? 'Would count against it: ' : 'Would support it: '}
                  {p.text}
                </p>
                {p.measure && <p className="text-micro text-ink-mute">Counted as: {p.ticker ? `${p.ticker} ` : ''}{p.measure}.</p>}
                <p className="text-micro text-ink">{statusWords(p)}.</p>
                <p className="text-micro text-ink-mute">{chanceWords(p)}</p>
              </li>
            ))}
          </ul>
        </div>
      ))}
      {!data.evidence && notes.length === 0 && <p className="text-micro text-ink-mute">Its statements were not checked against the evidence.</p>}
      {statements.length > 0 && (
        <Fold label={`Evidence behind its statements (${statements.length}${weak > 0 ? `, ${weak} not found` : ''})`}>
          <ul className="space-y-2 text-ink-dim">
            {statements.map((v, i) => (
              <li key={i} className="space-y-0.5">
                <p>{v.text}</p>
                {v.caution && <p className="text-micro text-caution">{v.caution}.</p>}
                {v.sources.map((t, j) => (
                  <p key={j} className="border-l-2 border-line pl-2 text-micro text-ink-mute">
                    {t}
                  </p>
                ))}
              </li>
            ))}
          </ul>
        </Fold>
      )}
      {later.length > 0 && (
        <Fold label={`Later alerts on the same subject (${later.length})`}>
          <ul className="space-y-1 text-ink-dim">
            {later.map((a) => (
              <li key={a.correlation_id}>
                {a.rule_name} <ClockTime value={a.detected_at} withDate seconds={false} />
              </li>
            ))}
          </ul>
        </Fold>
      )}
      {notes.map((n) => (
        <p key={n} className="text-micro text-ink-mute">
          {n}
        </p>
      ))}
    </section>
  );
}

export default function ScenarioRecord({ scenarioId }: { scenarioId?: string }) {
  const { data, error } = useSWR<ScenarioRecordResponse>(scenarioId ? `/scenarios/${encodeURIComponent(scenarioId)}/record` : null, fetcher, {
    revalidateOnFocus: false,
    shouldRetryOnError: false,
  });
  if (!scenarioId) return null;
  if (data) return <ScenarioRecordView data={data} />;
  return error ? <p className="text-micro text-ink-mute">The record of this scenario&apos;s predictions is not available.</p> : null;
}
