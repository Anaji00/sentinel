'use client';

/** Under a stock-page section: which of its sources are frozen or were read only in part. Silent when all are whole. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { gapLines, type GapSection, type SectionGaps, type SourceGapsResponse } from '../lib/sourceGaps';
import { POLL } from './ui/DataProvider';

export function SourceGapsView({ gaps, failed = false }: { gaps?: SectionGaps | null; failed?: boolean }) {
  const lines = failed ? ['Could not check whether the sources behind this were read in full.'] : gapLines(gaps);
  if (lines.length === 0) return null;
  return (
    <div role="note" className="space-y-0.5">
      {lines.map((l) => (
        <p key={l} className={`text-micro ${gaps && gaps.recorded > 0 ? 'text-caution' : 'text-ink-mute'}`}>
          {l}
        </p>
      ))}
    </div>
  );
}

export default function SourceGaps({ section }: { section: GapSection }) {
  const { data, error } = useSWR<SourceGapsResponse>('/stocks/source-gaps', fetcher, { refreshInterval: POLL.slow });
  // Said once a page, not under every section.
  const once = section === 'news';
  return (
    <>
      <SourceGapsView gaps={data?.sections[section]} failed={once && Boolean(error) && !data} />
      {once && data?.report === false && <p className="text-micro text-ink-mute">The daily report on each source could not be read, so late feeds are not named.</p>}
    </>
  );
}
