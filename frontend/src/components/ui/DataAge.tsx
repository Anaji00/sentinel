'use client';

/**
 * The page's one freshness line: amber when something the page uses is late, with every input and its age a tap away.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import { freshnessView, type FreshnessSource } from '../../lib/dataAge';
import { POLL } from './DataProvider';

export function DataAge({ uses, model = false }: { uses: string[]; model?: boolean }) {
  const { data, error } = useSWR<{ sources: FreshnessSource[] }>('/signals/freshness', fetcher, { refreshInterval: POLL.slow });
  const matrix = useSWR<{ model_as_of?: string | null }>(model ? '/signals/matrix' : null, fetcher, { refreshInterval: POLL.slow });
  if (!data && !error) return null;
  const view = freshnessView(data?.sources, uses, matrix.data?.model_as_of);
  const dot = view.tone === 'ok' ? 'bg-positive' : view.tone === 'late' ? 'bg-caution' : 'bg-ink-mute';
  return (
    <details className="group text-micro">
      <summary className={`flex cursor-pointer list-none items-start gap-2 ${view.tone === 'late' ? 'text-caution' : 'text-ink-mute'} hover:text-ink`}>
        <span aria-hidden className={`mt-1 h-2 w-2 shrink-0 rounded-full ${dot}`} />
        <span>
          {view.text} <span className="underline underline-offset-2 group-open:hidden">Show each input</span>
        </span>
      </summary>
      {view.rows.length > 0 && (
        <ul className="mt-1.5 space-y-0.5 pl-4 text-ink-dim">
          {view.rows.map((r) => (
            <li key={r.name}>
              <span className="text-ink">{r.name}</span>: {r.age}
              {r.newest ? ` (newest ${r.newest.slice(0, 16).replace('T', ' ')} UTC)` : ''}
              {r.late ? <span className="text-caution">, later than expected</span> : ''}
            </li>
          ))}
        </ul>
      )}
    </details>
  );
}

export default DataAge;
