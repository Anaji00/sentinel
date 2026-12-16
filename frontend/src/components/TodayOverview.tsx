'use client';

/**
 * Today: the home page's first screen.
 *
 * The live console below it answers "is every feed flowing?". This answers
 * what a person opens the app for: how the model portfolio is doing against
 * the S&P 500, which stocks have the strongest evidence today, and who is
 * watching the public -- each a click from its full page.
 */

import { DataAge } from './ui/DataAge';
import { CollectionGaps } from './CollectionGaps';
import { RegimeStrip } from './RegimeStrip';
import { modelDataNote } from '../lib/headlines';
import React, { useSyncExternalStore } from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';
import { fetcher } from '../lib/api';
import { ABSENT, formatNumber } from '../lib/format';
import { TopCalls } from './TopCalls';
import StockSearch from './StockSearch';
import { NewsMovers } from './StockNews';
import SubjectBoard from './SubjectBoard';
import MarketPulse from './MarketPulse';
import { WhoIsWatching } from './WhoIsWatching';
import { usePreferences } from '../lib/preferences';
import { BookReplay } from './BookReplay';
import type { BookOrder } from '../lib/bookReplay';
import { LoadingLines } from './ui/Skeleton';

interface PortfolioData {
  summary: { sessions: number; return_pct?: number; spy_return_pct?: number; excess_pct?: number };
  nav: { day: string; nav: number; spy_nav: number }[];
  holdings: { long: { ticker: string }[]; short: { ticker: string }[] };
  orders?: BookOrder[];
  state?: { next_rebalance_in_sessions: number | null };
}

interface BoardRow {
  ticker: string;
  name: string | null;
  verdict?: string;
  confidence?: 'higher' | 'moderate' | 'low' | 'none';
  lean: number;
  ret_1d: number | null;
}

/** "+1.23%" / "-0.40%"; absent when the figure is. */
export function signedPct(v: number | null | undefined, digits = 2): string {
  if (v == null || !Number.isFinite(v)) return ABSENT;
  return `${v >= 0 ? '+' : ''}${v.toFixed(digits)}%`;
}

/** A greeting for the reader's own time of day. */
export function greeting(hour: number): string {
  if (hour < 5) return 'Working late';
  if (hour < 12) return 'Good morning';
  if (hour < 18) return 'Good afternoon';
  return 'Good evening';
}

/** Points for a two-line sparkline (portfolio vs S&P), scaled to one box. */
export function sparkPoints(
  values: number[],
  lo: number,
  hi: number,
  w: number,
  h: number,
): string {
  const span = hi - lo || 1;
  return values
    .map(
      (v, i) =>
        `${((i / Math.max(1, values.length - 1)) * w).toFixed(1)},${(h - ((v - lo) / span) * h).toFixed(1)}`,
    )
    .join(' ');
}

const noSubscribe = () => () => {};
const clientDay = () => {
  const d = new Date();
  return `${greeting(d.getHours())}|${d.toLocaleDateString(undefined, { weekday: 'long', month: 'long', day: 'numeric' })}`;
};
const serverDay = () => 'Welcome back|';

/** The practice portfolio against the S&P 500 as a chart you can play back, with one line of fine print. */
function BookLead() {
  const { data, error, mutate } = useSWR<PortfolioData>('/predictions/model-portfolio', fetcher);
  const sessions = data?.summary.sessions ?? 0;
  return (
    <section aria-label="The paper book against the S&P 500" className="space-y-3">
      <p className="text-micro text-ink-mute">Model portfolio, practice money</p>
      {!data ? (
        failedWithout(error, data) ? (
          <PanelError inline what="the model portfolio" onRetry={() => void mutate()} />
        ) : (
          <LoadingLines />
        )
      ) : (
        <>
          <BookReplay nav={data.nav} orders={data.orders} />
          <p className="max-w-prose text-micro text-ink-mute">
            {formatNumber(sessions, { decimals: 0 })} trading days in
            {sessions < 60 ? '. Too early to tell skill from luck.' : '.'}{' '}
            {data.holdings.long.length}{' '}buys and {data.holdings.short.length}{' '}bets against, on top of an S&amp;P 500 core
            {data.state?.next_rebalance_in_sessions != null ? `; next rebalance in ${data.state.next_rebalance_in_sessions} days` : ''}.{' '}
            <Link href="/performance" className="text-accent hover:underline">
              See every holding and trade
            </Link>
          </p>
        </>
      )}
    </section>
  );
}

/** Stocks with the most agreement across the evidence today: a plain ruled list, direction in words and an arrow. */
function EvidenceLedger() {
  const { data, error, mutate } = useSWR<{ board: BoardRow[]; model_as_of?: string | null }>('/signals/matrix', fetcher);
  const rows = (data?.board ?? [])
    .filter((r) => r.confidence === 'higher' || r.confidence === 'moderate')
    .sort((a, b) => Math.abs(b.lean) - Math.abs(a.lean))
    .slice(0, 6);
  return (
    <section aria-label="Strongest evidence today" className="space-y-2 border-t border-line pt-4">
      <div className="flex items-baseline justify-between gap-3">
        <h2 className="text-xs font-semibold uppercase tracking-[0.08em] text-ink-mute">Strongest evidence</h2>
        {data && <span className="text-micro text-ink-mute">{modelDataNote(data.model_as_of, new Date()).trim()}</span>}
        <Link href="/calls" className="text-xs text-accent hover:underline">
          Open the signal board
        </Link>
      </div>
      {!data ? (
        failedWithout(error, data) ? (
          <PanelError inline what="today's evidence" onRetry={() => void mutate()} />
        ) : (
          <LoadingLines />
        )
      ) : rows.length === 0 ? (
        <p className="text-xs text-ink-mute">Nothing with enough evidence. Quiet days are normal.</p>
      ) : (
        <ul>
          {rows.map((r) => (
            <li key={r.ticker} className="flex items-baseline justify-between gap-4 border-t border-line/60 py-1.5 text-xs first:border-t-0">
              <Link href={`?t=${encodeURIComponent(r.ticker)}`} className="min-w-0 truncate hover:text-accent">
                <span className="symbol text-ink">{r.ticker}</span> <span className="text-ink-mute">{r.name}</span>
              </Link>
              <span className={`shrink-0 font-mono ${r.lean >= 0 ? 'text-positive' : 'text-negative'}`}>{r.lean >= 0 ? '▲ leans up' : '▼ leans down'}</span>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

const SHORTCUTS: [string, string, string][] = [
  ['/watch', 'Look up your town', 'Cameras, agencies and the rules they follow'],
  ['/calls', 'Look up a stock', 'Prices, fund holders and every signal'],
  ['/calls?view=signals', 'Trade signals', 'Only patterns proven on years of data'],
  ['/watch#protect', 'Protect yourself', 'A privacy plan in two minutes'],
];

import ChangesDigest from './ChangesDigest';
import WatchStrip from './WatchStrip';

export function TodayOverview() {
  // The reader's clock, read on the client only: the server renders the
  // neutral fallback and hydration swaps in the local greeting and date.
  const [hello, today] = useSyncExternalStore(noSubscribe, clientDay, serverDay).split('|');
  const focus = usePreferences().prefs?.focus ?? 'both';
  return (
    <div className="space-y-4">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-display font-semibold leading-tight text-ink">{hello}</h1>
          <p className="text-sm text-ink-mute">
            {today ? `${today} · ` : ''}Here&apos;s what matters today.
          </p>
        </div>
        <nav aria-label="Shortcuts" className="flex flex-wrap gap-2">
          {SHORTCUTS.map(([href, label, hint]) => (
            <Link
              key={href}
              href={href}
              title={hint}
              className="rounded-full border border-line bg-raised px-3 py-1.5 text-xs text-ink-dim hover:border-line-accent hover:text-ink"
            >
              {label}
            </Link>
          ))}
        </nav>
      </header>
      <StockSearch />
      {/* The chart takes the full width. Your stocks and what changed share the row below, so neither leaves a near-empty column. */}
      <div className="space-y-8">
        <div className="min-w-0 space-y-3">
          <DataAge model uses={['daily history', 'model', 'trade ideas']} />
          <CollectionGaps />
          <BookLead />
        </div>
        <div className="grid gap-x-10 gap-y-6 lg:grid-cols-[minmax(0,2fr)_minmax(16rem,1fr)]">
          <div className="min-w-0 space-y-8">
            <WatchStrip />
            <RegimeStrip />
          </div>
          <aside className="min-w-0 lg:border-l lg:border-line lg:pl-8">
            <ChangesDigest />
          </aside>
        </div>
      </div>
      {/* What leads follows what this person said they came for (the welcome's
          choice, saved on the account); "both" keeps the two halves at equal
          weight, stocks first. */}
      {focus === 'civic' ? (
        <>
          <WhoIsWatching />
          <TopCalls />
        </>
      ) : (
        <>
          <TopCalls />
          <WhoIsWatching />
        </>
      )}
      <NewsMovers />
      <SubjectBoard />
      <MarketPulse />
      <EvidenceLedger />
    </div>
  );
}

export default TodayOverview;
