'use client';

/**
 * County jobs and unemployment (reports/Everyday reader features - 16 Dec.md, F5): each county's latest unemployment rate in the
 * reader's state, its change on a year earlier and the labour force, from BLS Local Area Unemployment Statistics. A county with no
 * figure for the latest month says so instead of showing zero.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import { monthWords, rateChangeWords, type Jobs } from '../lib/everyday';
import { Button } from './ui/Button';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

type JobsOrder = 'highest' | 'name';

export default function CountyJobs({ state, county, onCounty }: { state: string; county: string | null; onCounty: (f: string) => void }) {
  const { data, error } = useSWR<Jobs>(`/everyday/local/jobs?state=${state}`, fetcher, { revalidateOnFocus: false });
  const [order, setOrder] = React.useState<JobsOrder>('highest');
  const [all, setAll] = React.useState(false);
  if (failedWithout(error, data)) return <PanelError what="county jobs" inline />;
  if (!data) return <LoadingLines lines={4} label="Loading county jobs" />;
  if (data.status === 'not_collected') return <p role="status" className="text-xs text-ink-mute">County jobs for {data.state_name} are not collected yet; BLS figures are read once a day.</p>;
  if (data.status !== 'ok') return <p role="status" className="text-xs text-ink-mute">County jobs for {data.state_name} could not be read just now.</p>;
  if (data.counties.length === 0) return <p role="status" className="text-xs text-ink-mute">BLS lists no county figures for {data.state_name}.</p>;
  const sorted = order === 'name' ? data.counties
    : [...data.counties].sort((a, b) => (b.rate ?? -1) - (a.rate ?? -1) || a.name.localeCompare(b.name));
  const picked = county ? sorted.find((c) => c.fips === county) : undefined;
  const rows = all ? sorted : sorted.slice(0, 12);
  const noYearAgo = data.year_ago_reported === false;
  return (
    <div className="space-y-2">
      <p className="text-micro text-ink-mute">
        Unemployment in {monthWords(data.latest_month)}{data.counties.some((c) => c.prelim) ? ' (preliminary)' : ''}, not seasonally adjusted.
        {noYearAgo && ` BLS published no county figures for ${monthWords(data.year_ago_month)}, so there is no change on a year earlier.`}
      </p>
      {picked && (
        <p className="text-xs text-ink">
          {picked.name}: {picked.rate != null ? `${formatNumber(picked.rate, { decimals: 1 })}% unemployed` : `no figure for ${monthWords(picked.month)}`}
          {picked.unemployed != null && picked.labor_force != null
            ? `, ${formatNumber(picked.unemployed, { decimals: 0 })} people of a labour force of ${formatNumber(picked.labor_force, { decimals: 0 })}` : ''}
          {rateChangeWords(picked.change) ? `; ${rateChangeWords(picked.change)}` : ''}.
        </p>
      )}
      <div className="flex flex-wrap items-center gap-1 text-micro">
        <span className="text-ink-mute">Order:</span>
        <Button variant="ghost" size="sm" pressed={order === 'highest'} onClick={() => setOrder('highest')}>highest rate</Button>
        <Button variant="ghost" size="sm" pressed={order === 'name'} onClick={() => setOrder('name')}>by name</Button>
      </div>
      <ul className="space-y-0.5">
        {rows.map((c) => (
          <li key={c.fips}>
            <Button variant="ghost" size="sm" pressed={county === c.fips} onClick={() => onCounty(c.fips)}
              className="w-full justify-between! gap-2 px-1! text-left hover:bg-accent/10">
              <span className="truncate text-ink">{c.name}</span>
              <span className="shrink-0 font-mono tabular-nums text-ink-mute">
                {c.rate != null ? `${formatNumber(c.rate, { decimals: 1 })}%` : 'no figure'}
                {c.change != null ? ` · ${formatNumber(c.change, { decimals: 1, signed: true })} pts` : ''}
              </span>
            </Button>
          </li>
        ))}
      </ul>
      {!all && data.counties.length > 12 && (
        <Button variant="link" onClick={() => setAll(true)} className="text-micro">All {data.counties.length} counties</Button>
      )}
      <p className="text-micro text-ink-mute">
        Change is in percentage points on the same month a year earlier. Source:{' '}
        <a href={data.source} target="_blank" rel="noreferrer" className="underline">BLS Local Area Unemployment Statistics</a>. {data.basis}
      </p>
    </div>
  );
}
