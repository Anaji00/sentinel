'use client';

/**
 * Headline check: for stories naming one stock, did the stock actually do what the headline says, are the headline's figures in the
 * article text we hold, and does the headline state firmly what the story calls tentative? Rules only, no AI. The wording describes
 * what was measured; it never calls a story false.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { STATUS_WORDS, VERDICT_WORDS, type HeadlineChecks, type HeadlineItem, type HeadlineStatus } from '../lib/everyday';
import { StockLink } from './StockDrawer';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const FILTERS: { key: HeadlineStatus | 'judged'; label: string }[] = [
  { key: 'flagged', label: 'Says more than we can back' },
  { key: 'judged', label: 'Everything judged' },
  { key: 'pending', label: 'Too early to tell' },
];

const STATUS_CLASS: Record<HeadlineStatus, string> = {
  flagged: 'text-caution',
  checks_out: 'text-positive',
  pending: 'text-ink-mute',
  not_judged: 'text-ink-mute',
};

function when(iso: string | null): string {
  if (!iso) return '';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? '' : d.toLocaleString('en-US', { weekday: 'short', hour: 'numeric', minute: '2-digit', timeZone: 'America/New_York' });
}

function Item({ it }: { it: HeadlineItem }) {
  return (
    <li className="space-y-1 border-b border-line pb-2 last:border-0">
      <div className="flex items-baseline gap-2 text-xs">
        {it.ticker ? <StockLink ticker={it.ticker} className="shrink-0 font-mono font-semibold text-ink hover:text-accent" /> : null}
        {it.url ? (
          <a href={it.url} target="_blank" rel="noreferrer" className="min-w-0 text-ink hover:text-accent">{it.headline}</a>
        ) : (
          <span className="min-w-0 text-ink">{it.headline}</span>
        )}
      </div>
      <p className="text-micro text-ink-mute">
        <span className={STATUS_CLASS[it.status]}>{STATUS_WORDS[it.status]}</span>
        {it.source ? ` · ${it.source.replace(/_/g, ' ')}` : ''}
        {it.occurred_at ? ` · ${when(it.occurred_at)}` : ''}
      </p>
      {it.findings.length > 0 && (
        <ul className="space-y-0.5">
          {it.findings.map((f, i) => (
            <li key={i} className="text-micro text-ink-mute">
              <span className="font-semibold text-ink">{VERDICT_WORDS[f.verdict]}:</span> {f.text}
            </li>
          ))}
        </ul>
      )}
    </li>
  );
}

export default function HeadlineCheck() {
  const { data, error } = useSWR<HeadlineChecks>('/everyday/headlines?hours=36', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const [filter, setFilter] = React.useState<(typeof FILTERS)[number]['key']>('flagged');
  const items = (data?.items ?? []).filter((i) =>
    filter === 'judged' ? i.status === 'flagged' || i.status === 'checks_out' : i.status === filter);
  const c = data?.counts;
  return (
    <section aria-label="Headline check" className="space-y-3 rounded-md border border-line bg-raised p-4">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="text-sm font-semibold text-ink">Headline check</h2>
        {c && (
          <span className="text-micro text-ink-mute">
            Last 36 hours: {c.flagged} flagged, {c.checks_out} check out, {c.pending} too early, {c.not_judged} nothing to check
          </span>
        )}
      </div>
      <div role="tablist" aria-label="Which headlines" className="flex flex-wrap gap-1">
        {FILTERS.map((f) => (
          <button key={f.key} type="button" role="tab" aria-selected={filter === f.key} onClick={() => setFilter(f.key)}
            className={`rounded px-2 py-0.5 text-micro ${filter === f.key ? 'bg-accent/15 text-accent' : 'text-ink-mute hover:text-ink'}`}>
            {f.label}
          </button>
        ))}
      </div>
      {failedWithout(error, data) ? (
        <PanelError what="the headline check" inline />
      ) : !data ? (
        <LoadingLines lines={4} label="Checking headlines" />
      ) : items.length === 0 ? (
        <p role="status" className="text-xs text-ink-mute">No headlines in this group right now.</p>
      ) : (
        <ul className="max-h-[32rem] space-y-2 overflow-y-auto pr-1">
          {items.slice(0, 60).map((it) => <Item key={it.event_id} it={it} />)}
        </ul>
      )}
      <p className="text-micro text-ink-mute">
        Moves are checked against the stock&apos;s closing price for the session the story is about, for stories naming one stock.
        A headline written mid-day can be right when written and still shrink by the close. Figures are checked against the article
        summary we hold, not the full article. Rules only; no AI reads these.
      </p>
    </section>
  );
}
