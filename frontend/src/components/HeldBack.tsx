'use client';

/**
 * On a stock: signals that were raised for it but held back before reaching the traded book, and why. An empty list
 * means nothing was held back, which is not the same as the stock being clear.
 */

import React from 'react';
import { okData, sectionFailed } from '../lib/evidence';
import { useEvidence } from '../lib/useEvidence';
import { formatNumber } from '../lib/format';
import { groupHeldBack, expectedMoveWords } from '../lib/heldBack';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export default function HeldBack({ ticker }: { ticker: string }) {
  const evidence = useEvidence(ticker);
  const section = evidence.data?.sections.held_back;
  // A source that has nothing to say is an empty list with its reason; a source that failed is an error.
  const data = okData(section) ?? (section?.status === 'missing' ? { ticker, count: 0, note: section.note, held_back: [] } : undefined);
  const failed = sectionFailed(section) || Boolean(evidence.error && !evidence.data);
  const groups = groupHeldBack(data?.held_back);

  return (
    <details className="rounded-md border border-line bg-inset p-3.5 text-xs">
      <summary className="flex cursor-pointer list-none items-center justify-between gap-2 text-ink-dim hover:text-ink">
        <span className="font-medium">
          Filtered-out signals (last 45 days){groups.length > 0 ? ` · ${groups.length}` : ''}
        </span>
        <span className="text-micro text-ink-mute">Show details ▾</span>
      </summary>
      <div className="mt-2.5 space-y-2 border-t border-line/60 pt-2.5">
        {failed ? (
          <PanelError what="the filtered signals" inline />
        ) : !data ? (
          <LoadingLines lines={2} label={`Loading filtered signals on ${ticker}`} />
        ) : groups.length === 0 ? (
          <p role="status" className="text-xs text-ink-mute">
            {data.note ?? `Nothing was filtered out on ${ticker}.`}
          </p>
        ) : (
          <ul className="space-y-2">
            {groups.map((g) => (
              <li key={g.key} className="space-y-0.5 text-xs">
                <p className="font-medium text-ink">{g.signal}</p>
                <p className="text-micro text-ink-dim">
                  {expectedMoveWords(g.expectedMove)} ({g.windows.join(', ')}), skipped due to {g.heldBackBy}.
                  {g.measured != null && g.required != null && (
                    <>
                      {' '}
                      Trades ${formatNumber(g.measured, { decimals: 1 })}M/day (minimum ${formatNumber(g.required, { decimals: 1 })}M).
                    </>
                  )}
                </p>
              </li>
            ))}
          </ul>
        )}
      </div>
    </details>
  );
}
