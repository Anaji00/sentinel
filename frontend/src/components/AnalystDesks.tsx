'use client';

/** A desk per analyst with its record, and a line on whether any two disagree right now. */

import React from 'react';
import useSWR from 'swr';
import { agentName } from '../lib/agentNames';
import { fetcher } from '../lib/api';
import { consensusLine, desks, recordWords, type ConsensusBrief, type Scorecard } from '../lib/newsroom';
import { POLL } from './ui/DataProvider';
import { LoadingLines } from './ui/Skeleton';

export function AnalystDesks() {
  const { data, error } = useSWR<{ scorecards?: Scorecard[]; consensus?: ConsensusBrief | null }>('/agents/swarm', fetcher, { refreshInterval: POLL.slow });
  if (error) return <p className="text-xs text-ink-mute">The analysts&apos; records could not be read just now.</p>;
  if (!data) return <LoadingLines lines={3} label="Loading the analysts' records" />;
  const rows = desks(data.scorecards);
  return (
    <section aria-label="Each analyst's record" className="space-y-2">
      <p className="text-lead font-semibold leading-snug text-ink">{consensusLine(data.consensus)}</p>
      {rows.length === 0 ? (
        <p className="text-xs text-ink-mute">No analyst has a graded call yet.</p>
      ) : (
        <ul className="grid gap-2 sm:grid-cols-2 xl:grid-cols-3">
          {rows.map((d) => (
            <li key={d.agent} className="space-y-1.5 rounded-md border border-line bg-raised p-3 transition-colors hover:border-line-strong">
              <p className="text-sm font-semibold text-ink">{agentName(d.agent)}</p>
              {d.graded > 0 && (
                <div className="flex flex-wrap gap-0.5" aria-hidden>
                  {Array.from({ length: Math.min(d.graded, 40) }, (_, i) => (
                    <span key={i} className={`h-2 w-2 rounded-full ${i < Math.round((d.right / d.graded) * Math.min(d.graded, 40)) ? 'bg-positive' : 'bg-negative/70'}`} />
                  ))}
                </div>
              )}
              <p className="text-xs text-ink-dim">{recordWords(d)}</p>
              <p className="text-micro text-ink-mute">
                Scored on {d.topics} topic{d.topics === 1 ? '' : 's'}
                {d.graded > 40 ? '; the dots show the share, not each call' : ''}.
              </p>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export default AnalystDesks;
