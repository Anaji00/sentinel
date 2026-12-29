'use client';

/**
 * Calls: one workspace for "what should I do with which stock".
 *
 * Stock calls, Signal board and Trade signals were three pages answering the
 * same question from three endpoints. Here the unusual-activity list, the
 * model's call cards and the evidence for whichever stock is selected sit side
 * by side: picking a row updates the evidence instead of leaving the page.
 */

import { SignalTug } from './SignalTug';
import { Button } from './ui/Button';
import React, { useMemo, useState, useEffect } from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { directionMark, formatCurrency, securityName } from '../lib/format';
import { TickerEvidence } from './ConvergingEvidence';
import TradeIdeas from './TradeIdeas';
import { POLL } from './ui/DataProvider';
import { EmptyState } from './ui/EmptyState';
import { LoadingLines } from './ui/Skeleton';

interface Count {
  bull: number;
  bear: number;
}

/** The fields of a Signal board row this list reads. */
export interface BoardRow {
  ticker: string;
  name: string | null;
  price: number | null;
  ret_1d: number | null;
  net: number;
  votes: number;
  proven: Count;
  supported: Count;
  published: Count;
  verdict?: string;
  confidence?: 'higher' | 'moderate' | 'low' | 'none';
}

const CONFIDENCE_RANK: Record<string, number> = { higher: 0, moderate: 1, low: 2, none: 3 };

export type Tier = 'all' | 'proven' | 'model';

/** The board's confidence in words a reader can act on. */
export function confidenceWords(c: BoardRow['confidence'] | string | null | undefined): string {
  switch (c) {
    case 'higher':
      return 'strong evidence';
    case 'moderate':
      return 'some evidence';
    case 'low':
      return 'weak evidence';
    default:
      return '';
  }
}

/** "7 of 7 weighted points lean down": net weighted points (3 proven / 2 model / 1 published) over total points. */
export function votesWords(net: number, votes: number): string {
  const n = Math.abs(Math.round(net));
  const v = Math.round(votes);
  return `${n} of ${v} weighted point${v === 1 ? '' : 's'} lean${v === 1 && n === 1 ? 's' : ''} ${net > 0 ? 'up' : 'down'}`;
}

/** Strongest leans first: confidence, then how lopsided the votes are. */
export function rankBoard(rows: BoardRow[], tier: Tier = 'all'): BoardRow[] {
  return rows
    .filter((r) => r.net !== 0)
    .filter((r) =>
      tier === 'proven'
        ? r.proven.bull + r.proven.bear > 0
        : tier === 'model'
          ? r.proven.bull + r.proven.bear + r.supported.bull + r.supported.bear > 0
          : true,
    )
    .sort(
      (a, b) =>
        (CONFIDENCE_RANK[a.confidence ?? 'none'] ?? 3) - (CONFIDENCE_RANK[b.confidence ?? 'none'] ?? 3) ||
        Math.abs(b.net) / Math.max(1, b.votes) - Math.abs(a.net) / Math.max(1, a.votes),
    );
}

function UnusualList({
  selected,
  onSelect,
  tier,
  onTierChange,
}: {
  selected: string | null;
  onSelect: (t: string) => void;
  tier: Tier;
  onTierChange: (t: Tier) => void;
}) {
  const { data, error } = useSWR<{ board: BoardRow[] }>('/signals/matrix', fetcher, { refreshInterval: POLL.standard });
  const rows = useMemo(() => rankBoard(data?.board ?? [], tier).slice(0, 40), [data, tier]);
  return (
    <section aria-label="Unusual activity" className="flex min-h-0 flex-col overflow-hidden border-t border-line">
      <div className="flex items-center justify-between gap-2 border-b border-line py-2.5">
        <div>
          <h2 className="title-3 text-ink">Stocks to look at</h2>
          <p className="text-micro text-ink-mute">Strongest evidence first</p>
        </div>
        <label className="sr-only" htmlFor="calls-tier">Which evidence to count</label>
        <select
          id="calls-tier"
          value={tier}
          onChange={(e) => onTierChange(e.target.value as Tier)}
          className="rounded-md border border-line bg-inset px-2 py-1 text-xs text-ink-dim"
        >
          <option value="all">Count everything</option>
          <option value="model">Tested evidence only</option>
          <option value="proven">Proven evidence only</option>
        </select>
      </div>
      {error ? (
        <EmptyState kind="error" title="Could not load the board" detail="The signal service did not answer." />
      ) : !data ? (
        <LoadingLines lines={6} label="Reading the board" />
      ) : rows.length === 0 ? (
        <EmptyState kind="empty" title="Nothing leans either way" detail="No stock has lopsided evidence at this tier." />
      ) : (
        <ul className="max-h-[640px] overflow-y-auto">
          {rows.map((r) => {
            const up = r.net > 0;
            const on = r.ticker === selected;
            const provenN = (r.proven?.bull ?? 0) + (r.proven?.bear ?? 0);
            const supportedN = (r.supported?.bull ?? 0) + (r.supported?.bear ?? 0);
            const publishedN = (r.published?.bull ?? 0) + (r.published?.bear ?? 0);
            const totalTier = provenN + supportedN + publishedN;
            const retPct = r.ret_1d != null && Number.isFinite(r.ret_1d) ? r.ret_1d * 100 : null;
            return (
              <li key={r.ticker}>
                <button
                  type="button"
                  onClick={() => onSelect(r.ticker)}
                  aria-pressed={on}
                  className={`flex w-full flex-col gap-1.5 border-b border-line/60 px-3 py-2.5 text-left transition-colors ${
                    on ? '!bg-sea' : 'hover:bg-overlay/50'
                  }`}
                >
                  <span className="flex w-full items-center justify-between gap-3">
                    <span className="min-w-0">
                      <span className="flex items-baseline gap-2">
                        <span className="font-mono text-sm font-semibold text-ink">{r.ticker}</span>
                        {r.price != null && Number.isFinite(r.price) && (
                          <span className="font-mono text-micro tabular-nums text-ink-dim">
                            {formatCurrency(r.price, { decimals: 2 })}
                          </span>
                        )}
                        {retPct != null && (
                          <span className={`font-mono text-micro tabular-nums ${retPct > 0 ? 'text-positive' : retPct < 0 ? 'text-negative' : 'text-ink-mute'}`}>
                            {retPct > 0 ? '+' : ''}
                            {retPct.toFixed(1)}%
                          </span>
                        )}
                      </span>
                      <span className="block truncate text-micro text-ink-mute">{securityName(r.name)}</span>
                    </span>
                    <span className="shrink-0 text-right">
                      <span className={`block text-xs ${up ? 'text-positive' : 'text-negative'}`}>
                        {directionMark(r.net)} {votesWords(r.net, r.votes)}
                      </span>
                      <span className="block text-micro text-ink-mute">{confidenceWords(r.confidence)}</span>
                    </span>
                  </span>
                  {totalTier > 0 && (
                    <span
                      className="flex h-1 w-full overflow-hidden rounded-full bg-inset"
                      title={`Signal mix: ${provenN} proven · ${supportedN} model · ${publishedN} published`}
                    >
                      {provenN > 0 && <span className="h-full bg-positive" style={{ width: `${(provenN / totalTier) * 100}%` }} />}
                      {supportedN > 0 && <span className="h-full bg-accent" style={{ width: `${(supportedN / totalTier) * 100}%` }} />}
                      {publishedN > 0 && <span className="h-full bg-ink-mute/50" style={{ width: `${(publishedN / totalTier) * 100}%` }} />}
                    </span>
                  )}
                </button>
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}

/** Step through the lineup, strongest evidence first, with buttons or the left and right arrow keys. */
function LineupStep({ ticker, tier, onSelect }: { ticker: string; tier: Tier; onSelect: (t: string) => void }) {
  const { data } = useSWR<{ board: BoardRow[] }>('/signals/matrix', fetcher, { refreshInterval: POLL.standard });
  const order = useMemo(() => rankBoard(data?.board ?? [], tier).slice(0, 40).map((r) => r.ticker), [data, tier]);
  const at = order.indexOf(ticker);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
      const el = e.target as HTMLElement | null;
      // Arrow keys belong to a field, a slider or a menu when one has the focus.
      if (el && /^(INPUT|SELECT|TEXTAREA)$/.test(el.tagName)) return;
      if (e.metaKey || e.ctrlKey || e.altKey || document.querySelector('[role=dialog]')) return;
      const next = order[at + (e.key === 'ArrowRight' ? 1 : -1)];
      if (next) onSelect(next);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [order, at, onSelect]);
  if (at < 0 || order.length < 2) return null;
  return (
    <div className="flex items-center justify-between gap-2">
      <Button size="sm" disabled={at === 0} onClick={() => onSelect(order[at - 1])}>
        Previous
      </Button>
      <span className="font-mono text-micro text-ink-mute">
        {at + 1} of {order.length}
      </span>
      <Button size="sm" disabled={at === order.length - 1} onClick={() => onSelect(order[at + 1])}>
        Next
      </Button>
    </div>
  );
}

export default function CallsWorkspace() {
  const [selected, setSelected] = useState<string | null>(null);
  const [tier, setTier] = useState<Tier>('all');
  const [list, setList] = useState<'evidence' | 'picks'>('evidence');
  const { data } = useSWR<{ board: BoardRow[] }>('/signals/matrix', fetcher, { refreshInterval: POLL.standard });
  const filtered = useMemo(() => rankBoard(data?.board ?? [], tier).slice(0, 40), [data, tier]);
  const fallback = filtered[0]?.ticker ?? null;
  const ticker = selected && filtered.some((r) => r.ticker === selected) ? selected : fallback;
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div role="group" aria-label="Which list" className="flex flex-wrap gap-1.5">
          <Button size="sm" pressed={list === 'evidence'} onClick={() => setList('evidence')}>
            Unusual evidence
          </Button>
          <Button size="sm" pressed={list === 'picks'} onClick={() => setList('picks')}>
            The model&apos;s picks
          </Button>
        </div>
        <p className="text-micro text-ink-mute">
          {list === 'evidence'
            ? 'Stocks with unusual activity right now.'
            : 'Model rankings for the current holding period.'}
        </p>
      </div>
      {list === 'picks' ? (
        <TradeIdeas />
      ) : (
        <div className="grid grid-cols-1 items-start gap-x-12 gap-y-6 lg:grid-cols-[minmax(240px,0.9fr)_minmax(0,1.6fr)]">
          <UnusualList selected={ticker} onSelect={setSelected} tier={tier} onTierChange={setTier} />
          <aside aria-label="Evidence" className="space-y-4 border-t-2 border-ink pt-4 lg:sticky lg:top-0">
            {ticker ? (
              <>
                <div className="flex items-baseline justify-between gap-2">
                  <h2 className="title-2 text-ink">{ticker}</h2>
                  <Link
                    href={`/stock/${encodeURIComponent(ticker)}`}
                    className="text-xs font-medium text-accent hover:underline"
                  >
                    Open full stock page
                  </Link>
                </div>
                <SignalTug ticker={ticker} />
                <LineupStep ticker={ticker} tier={tier} onSelect={setSelected} />
                <TickerEvidence ticker={ticker} />
              </>
            ) : (
              <EmptyState kind="empty" title="Pick a stock" detail="Choose one from the list to see why it is moving." />
            )}
          </aside>
        </div>
      )}
    </div>
  );
}
