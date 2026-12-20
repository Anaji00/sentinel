'use client';

/**
 * What's coming: company results, the economic releases markets move on, Fed rate decisions and Treasury auctions over the next two
 * weeks, in one list by day, with what came out in the last three days beside it. A source that could not be read is named, so an
 * empty day never means "nothing" when it means "we could not check".
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { barLabel } from '../lib/candles';
import { KIND_WORDS, missingSources, visibleEntries, type Coming, type ComingDay, type ComingEntry } from '../lib/everyday';
import { StockLink } from './StockDrawer';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

const KIND_CLASS: Record<ComingEntry['kind'], string> = {
  fomc: 'bg-accent/15 text-accent',
  release: 'bg-raised text-ink border border-line',
  earnings: 'bg-raised text-ink-mute border border-line',
  auction: 'bg-raised text-ink-mute border border-line',
  trial: 'bg-raised text-ink-mute border border-line',
  fda: 'bg-raised text-ink border border-line',
};

function EntryLine({ e }: { e: ComingEntry }) {
  return (
    <li className="flex items-start gap-2 text-xs">
      <span className={`mt-0.5 shrink-0 rounded px-1.5 py-0.5 text-micro ${KIND_CLASS[e.kind]}`}>{KIND_WORDS[e.kind]}</span>
      <span className="min-w-0">
        <span className={e.importance === 'high' ? 'font-semibold text-ink' : 'text-ink'}>
          {e.ticker ? <StockLink ticker={e.ticker} className="font-mono font-semibold text-ink hover:text-accent" /> : null}
          {e.ticker ? ' reports results' : e.url ? <a href={e.url} target="_blank" rel="noreferrer" className="hover:text-accent">{e.title}</a> : e.title}
        </span>
        {e.time ? <span className="text-ink-mute"> · {e.time}</span> : null}
        {e.detail ? <span className="block text-micro text-ink-mute">{e.detail}</span> : null}
      </span>
    </li>
  );
}

function DayBlock({ d, limit }: { d: ComingDay; limit: number }) {
  const [open, setOpen] = React.useState(false);
  const { shown, hidden } = open ? { shown: d.entries, hidden: 0 } : visibleEntries(d.entries, limit);
  return (
    <div className="space-y-1">
      <h3 className="text-xs font-semibold text-ink">{day(d.date)}</h3>
      <ul className="space-y-1.5">
        {shown.map((e, i) => <EntryLine key={`${e.kind}-${e.title}-${i}`} e={e} />)}
      </ul>
      {hidden > 0 && (
        <Button variant="link" onClick={() => setOpen(true)} className="text-micro">
          and {hidden} more
        </Button>
      )}
    </div>
  );
}

export default function WhatsComing() {
  const { data, error } = useSWR<Coming>('/everyday/coming?days=14', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const missing = missingSources(data?.sources);
  const notYet = missingSources(data?.sources, ['not_collected']);
  return (
    <section aria-label="What's coming" className="space-y-3 rounded-md border border-line bg-raised p-4">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="text-sm font-semibold text-ink">What&apos;s coming</h2>
        <span className="text-micro text-ink-mute">Next two weeks · times are New York time</span>
      </div>
      {failedWithout(error, data) ? (
        <PanelError what="the calendar" inline />
      ) : !data ? (
        <LoadingLines lines={4} label="Loading the calendar" />
      ) : (
        <>
          {missing && (
            <p role="status" className="rounded border border-line px-2 py-1 text-micro text-ink-mute">
              Not available: {missing}. Days below may be missing those items.
            </p>
          )}
          {notYet && (
            <p role="status" className="rounded border border-line px-2 py-1 text-micro text-ink-mute">
              Not collected yet: {notYet}. They are gathered every few hours; days below may be missing those items.
            </p>
          )}
          {data.just_out.length > 0 && (
            <div className="space-y-2 rounded border border-line p-3">
              <h3 className="text-xs font-semibold text-ink">Just out</h3>
              <div className="grid gap-x-8 gap-y-3 md:grid-cols-2">
                {data.just_out.map((d) => <DayBlock key={`j-${d.date}`} d={d} limit={6} />)}
              </div>
            </div>
          )}
          {data.days.length === 0 ? (
            <p role="status" className="text-xs text-ink-mute">Nothing listed for the next two weeks from the sources that answered.</p>
          ) : (
            <div className="grid gap-x-8 gap-y-4 md:grid-cols-2">
              {data.days.map((d) => <DayBlock key={d.date} d={d} limit={8} />)}
            </div>
          )}
        </>
      )}
      <p className="text-micro text-ink-mute">
        Company results: dates the company or its data vendor has listed, for companies worth $10 billion or more. Release dates come
        from FRED, Fed meetings from the Federal Reserve, auctions from TreasuryDirect. Drug trials are Phase 3 studies run by listed
        companies whose main results the sponsor expects to collect that day (ClinicalTrials.gov); FDA advisers are advisory committee
        meetings from the FDA calendar. A forecast is an expectation, not a result.
      </p>
    </section>
  );
}
