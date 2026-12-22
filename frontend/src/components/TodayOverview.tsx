'use client';

/**
 * Today: calm editorial front page.
 *
 * Designed like a clean daily briefing rather than a cramped admin panel:
 * hairline dividers, generous whitespace, real percentage moves, and instant
 * paths for stock users, everyday readers, and public-records investigators.
 */

import React, { useState, useSyncExternalStore } from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatNumber, securityName } from '../lib/format';
import { modelDataNote } from '../lib/headlines';
import type { BookOrder } from '../lib/bookReplay';
import { BookReplay } from './BookReplay';
import ChangesDigest from './ChangesDigest';
import MarketPulse from './MarketPulse';
import { PortfolioChokepointRadar } from './PortfolioChokepointRadar';
import { RegimeStrip } from './RegimeStrip';
import { NewsMovers } from './StockNews';
import SubjectBoard from './SubjectBoard';
import { TopCalls } from './TopCalls';
import WatchStrip from './WatchStrip';
import { WhoIsWatching } from './WhoIsWatching';
import { Disclosure } from './ui/Disclosure';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';
import { Button } from './ui/Button';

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
  /** Daily return arrives as a decimal ratio (0.04 = +4.0%). */
  ret_1d: number | null;
}

interface SitRoomSummary {
  executive_digest?: {
    threat_posture?: string;
    active_crisis_count?: number;
  };
  macro_regime?: {
    regime?: string;
    stress_score?: number;
  };
}

interface OwnershipSummary {
  concentration?: { companies?: number };
  largest_holder?: { filer_id: string; companies: number }[];
}

interface CivicSummary {
  totals?: { devices?: number; agencies?: number };
}

/** "+1.23%" / "-0.40%"; absent when the figure is. */
export function signedPct(v: number | null | undefined, digits = 2): string {
  if (v == null || !Number.isFinite(v)) return ABSENT;
  return `${v >= 0 ? '+' : ''}${v.toFixed(digits)}%`;
}

/** Format a decimal return ratio (0.04 -> "+4.0%") cleanly. */
function formatReturnRatio(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return ABSENT;
  return signedPct(v * 100, 1);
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

const POPULAR_JUMP = ['NVDA', 'AAPL', 'MSFT', 'TSM', 'PLTR', 'AXON', 'XOM', 'LMT'];

type HomeLens = 'all' | 'stocks' | 'power';

function plainRegime(slug?: string): string {
  switch (slug) {
    case 'risk_on_expansion':
      return 'Normal growth market';
    case 'late_cycle_narrowing':
      return 'Narrow leadership';
    case 'vol_shock_deleveraging':
      return 'High volatility selloff';
    case 'credit_stress_crisis':
      return 'Credit stress';
    case 'geopolitical_stagflation_shock':
      return 'Geopolitical supply shock';
    default:
      return 'Normal market';
  }
}

function BookLead() {
  const { data, error, mutate } = useSWR<PortfolioData>('/predictions/model-portfolio', fetcher);
  const sessions = data?.summary.sessions ?? 0;
  return (
    <section aria-label="The paper book against the S&P 500" className="space-y-3 pt-1">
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
            {`${data.holdings.long.length} buys and ${data.holdings.short.length} shorts on top of an S&P 500 core`}
            {data.state?.next_rebalance_in_sessions != null
              ? `; next rebalance in ${data.state.next_rebalance_in_sessions} days`
              : ''}
            .{' '}
            <Link href="/performance" className="text-accent hover:underline">
              See every holding and trade →
            </Link>
          </p>
        </>
      )}
    </section>
  );
}

/** Borderless editorial list of the strongest moving signals today, with visual magnitude bars. */
function SignalsList() {
  const { data, error, mutate } = useSWR<{ board: BoardRow[]; model_as_of?: string | null }>(
    '/signals/matrix',
    fetcher,
  );
  const rows = React.useMemo(() => {
    const qualified = (data?.board ?? []).filter(
      (r) => r.confidence === 'higher' || r.confidence === 'moderate',
    );
    return [...qualified]
      .sort(
        (a, b) =>
          Math.abs(b.ret_1d ?? 0) - Math.abs(a.ret_1d ?? 0) ||
          Math.abs(b.lean) - Math.abs(a.lean),
      )
      .slice(0, 7);
  }, [data]);

  const maxAbsMove = React.useMemo(
    () => Math.max(0.01, ...rows.map((r) => Math.abs(r.ret_1d ?? 0))),
    [rows],
  );

  return (
    <section aria-label="Strongest stock signals" className="space-y-4">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <div className="space-y-0.5">
          <div className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-accent">
            Market Tape
          </div>
          <h2 className="font-serif text-2xl sm:text-3xl font-normal text-ink">
            Where the strongest signals are moving
          </h2>
          {data && (
            <p className="text-xs text-ink-mute">
              {modelDataNote(data.model_as_of, new Date()).trim() || 'Sorted by today’s move among stocks with multi-signal agreement.'}
            </p>
          )}
        </div>
        <Link href="/calls" className="text-xs font-medium text-accent hover:underline">
          Open full board →
        </Link>
      </div>

      {!data ? (
        failedWithout(error, data) ? (
          <PanelError inline what="today's signals" onRetry={() => void mutate()} />
        ) : (
          <LoadingLines lines={5} />
        )
      ) : rows.length === 0 ? (
        <p className="text-sm text-ink-mute">Nothing with strong agreement today. Quiet tapes happen.</p>
      ) : (
        <ul className="divide-y divide-line/60 border-y border-line/60">
          {rows.map((r) => {
            const pctWidth = Math.max(4, Math.min(100, (Math.abs(r.ret_1d ?? 0) / maxAbsMove) * 100));
            const up = (r.ret_1d ?? 0) >= 0;
            return (
              <li key={r.ticker}>
                <Link
                  href={`/stock/${encodeURIComponent(r.ticker)}`}
                  className="group grid grid-cols-[minmax(0,1fr)_auto] sm:grid-cols-[minmax(0,1.4fr)_8rem_auto] items-center gap-4 py-3 text-sm transition-colors hover:bg-raised/60 px-2 -mx-2 rounded-md"
                >
                  <span className="min-w-0 truncate">
                    <span className="font-mono font-semibold text-ink group-hover:text-accent">
                      {r.ticker}
                    </span>
                    {r.name && <span className="ml-2.5 text-ink-dim">{securityName(r.name)}</span>}
                  </span>
                  <div className="hidden sm:flex items-center" aria-hidden="true">
                    <div className="h-1.5 w-full rounded-full bg-inset overflow-hidden">
                      <div
                        className={`h-full rounded-full ${up ? 'bg-positive/70' : 'bg-negative/70'}`}
                        style={{ width: `${pctWidth}%` }}
                      />
                    </div>
                  </div>
                  <span className="flex items-center gap-4 shrink-0 font-mono text-xs">
                    {r.ret_1d != null && (
                      <span className={`w-14 text-right font-semibold ${up ? 'text-positive' : 'text-negative'}`}>
                        {formatReturnRatio(r.ret_1d)}
                      </span>
                    )}
                    <span
                      className={`w-24 text-right font-sans text-xs ${r.lean > 0 ? 'text-positive' : r.lean < 0 ? 'text-negative' : 'text-ink-mute'}`}
                      title="Which way the model's signals point for the coming days, not today's move"
                    >
                      {r.lean > 0 ? 'Bullish lean' : r.lean < 0 ? 'Bearish lean' : 'Balanced'}
                    </span>
                  </span>
                </Link>
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}

/** Live broadsheet front-page masthead + 3-column hairline summary. */
function BroadsheetHeader({
  today,
  lens,
  setLens,
}: {
  today: string;
  lens: HomeLens;
  setLens: (id: HomeLens) => void;
}) {
  const { data: matrix } = useSWR<{ board: BoardRow[] }>('/signals/matrix', fetcher);
  const { data: sit, error: sitError, isLoading: sitLoading } = useSWR<SitRoomSummary>('/intel/situation-room', fetcher);
  const { data: own } = useSWR<OwnershipSummary>('/ownership/overview', fetcher);
  const { data: civic } = useSWR<CivicSummary>('/civic/summary', fetcher);

  const topMover = React.useMemo(() => {
    const board = matrix?.board ?? [];
    const qualified = board.filter(
      (r) => (r.confidence === 'higher' || r.confidence === 'moderate') && r.ret_1d != null,
    );
    const pool = qualified.length > 0 ? qualified : board;
    return [...pool].sort((a, b) => Math.abs(b.ret_1d ?? 0) - Math.abs(a.ret_1d ?? 0))[0] ?? null;
  }, [matrix]);

  const bigTwoShare = React.useMemo(() => {
    const total = own?.concentration?.companies ?? 0;
    if (!total) return null;
    const byId = new Map((own?.largest_holder ?? []).map((h) => [h.filer_id, h.companies]));
    const two = (byId.get('VANGUARD') ?? 0) + (byId.get('BLACKROCK') ?? 0);
    return Math.round((two / total) * 100);
  }, [own]);

  // "Markets calm" is a claim, and it was being made from an absent answer: `?? 'CALM'` printed it in 3xl serif on the front page whenever
  // the situation room failed or had not replied yet. The headline now says which of the three it is.
  const postureValue = sit?.executive_digest?.threat_posture ?? null;
  const postureKnown = !sitError && postureValue != null;
  const posture = postureValue;
  const devices = civic?.totals?.devices;

  return (
    <div className="space-y-6">
      {/* Edition Dateline + Lens Switcher */}
      <div className="editorial-rule flex flex-wrap items-center justify-between gap-3 pb-2.5">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-micro uppercase tracking-[0.15em] text-ink-mute">
          <span className="font-semibold text-ink">Sentinel Front Page</span>
          {today && (
            <>
              <span aria-hidden="true">·</span>
              <span>{today}</span>
            </>
          )}
        </div>
        <nav aria-label="Choose your view" className="flex items-center gap-4 text-xs">
          {([
            ['all', 'Everything'],
            ['stocks', 'Stocks'],
            ['power', 'Money & Watch'],
          ] as const).map(([id, label]) => {
            const active = lens === id;
            return (
              <Button
                variant="ghost"
                key={id}
                type="button"
                aria-pressed={active}
                onClick={() => setLens(id)}
                className={`cursor-pointer px-1 py-0.5 border-b-2 rounded-none transition-colors !bg-transparent ${
                  active
                    ? 'border-accent text-ink font-semibold'
                    : 'border-transparent text-ink-mute hover:text-ink'
                }`}
              >
                {label}
              </Button>
            );
          })}
        </nav>
      </div>

      {/* Attention-Grabbing Live Broadsheet Headline */}
      <header className="space-y-3">
        <h1 className="max-w-4xl font-serif text-3xl sm:text-5xl font-normal leading-[1.06] tracking-tight text-ink">
          {topMover && topMover.ret_1d != null ? (
            <>
              <Link
                href={`/stock/${encodeURIComponent(topMover.ticker)}`}
                className="underline decoration-accent/60 underline-offset-4 hover:text-accent"
              >
                {topMover.ticker}
              </Link>{' '}
              moved{' '}
              <span className={topMover.ret_1d >= 0 ? 'text-positive' : 'text-negative'}>
                {formatReturnRatio(topMover.ret_1d)}
              </span>
              {bigTwoShare != null ? (
                <>
                  {' '}— while two firms still lead{' '}
                  <Link href="/money" className="text-civic hover:underline">
                    {bigTwoShare}% of tracked stocks
                  </Link>
                  .
                </>
              ) : (
                '. Here is what moved and who owns it.'
              )}
            </>
          ) : (
            <>
              Follow the money.{' '}
              <span className="text-civic">Check who&apos;s watching.</span>{' '}
              Read the filings.
            </>
          )}
        </h1>
      </header>

      {/* 3-Column Hairline Lead */}
      <section
        aria-label="Front page summary"
        className="grid grid-cols-1 md:grid-cols-3 gap-y-6 md:gap-y-0 md:divide-x md:divide-line/60 border-y border-line/60 py-5"
      >
        {/* 1. Stocks */}
        <div className="md:pr-6 flex flex-col justify-between gap-3">
          <div className="space-y-1.5">
            <div className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-accent">
              01 · Biggest Move
            </div>
            {topMover ? (
              <>
                <div className="flex items-baseline gap-3">
                  <Link
                    href={`/stock/${encodeURIComponent(topMover.ticker)}`}
                    className="font-serif text-3xl text-ink hover:text-accent leading-none"
                  >
                    {topMover.ticker}
                  </Link>
                  <span
                    className={`font-mono text-sm font-semibold ${
                      (topMover.ret_1d ?? 0) >= 0 ? 'text-positive' : 'text-negative'
                    }`}
                  >
                    {formatReturnRatio(topMover.ret_1d)}
                  </span>
                </div>
                <p className="text-xs text-ink-dim truncate">
                  {topMover.name ?? topMover.ticker}
                </p>
              </>
            ) : (
              <LoadingLines lines={2} />
            )}
          </div>
          <Link href="/calls" className="text-xs font-medium text-accent hover:underline">
            Browse all signals →
          </Link>
        </div>

        {/* 2. World & Economy */}
        <div className="md:px-6 flex flex-col justify-between gap-3">
          <div className="space-y-1.5">
            <div className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-ink-mute">
              02 · World &amp; Supply Chains
            </div>
            <div className="font-serif text-3xl text-ink leading-none">
              {!postureKnown
                ? sitLoading
                  ? 'Checking…'
                  : 'Status unavailable'
                : posture === 'CALM'
                  ? 'Markets calm'
                  : posture === 'GUARDED'
                    ? 'Watchful'
                    : posture === 'ELEVATED'
                      ? 'Elevated risk'
                      : 'High alert'}
            </div>
            <p className="text-xs text-ink-dim">
              {plainRegime(sit?.macro_regime?.regime)}
              {/* "shipping lanes clear" is the same invention as "Markets calm": it was the else-branch of an absent count, so an outage
                  reported clear lanes. Only a delivered answer gets to say that. */}
              {sit?.executive_digest?.active_crisis_count
                ? ` · ${sit.executive_digest.active_crisis_count} active disruption`
                : postureKnown
                  ? ' · shipping lanes clear'
                  : ''}
            </p>
          </div>
          <Link href="/intel?view=sim" className="text-xs font-medium text-accent hover:underline">
            Run a what-if shock →
          </Link>
        </div>

        {/* 3. Ownership & Watchlight */}
        <div className="md:pl-6 flex flex-col justify-between gap-3">
          <div className="space-y-1.5">
            <div className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-civic">
              03 · Power &amp; Public Watch
            </div>
            <div className="font-serif text-3xl text-ink leading-none">
              {bigTwoShare != null ? `Two firms lead ${bigTwoShare}%` : 'Who owns the market'}
            </div>
            <p className="text-xs text-ink-dim">
              {devices != null
                ? `${formatNumber(devices, { decimals: 0 })} police cameras mapped nationwide.`
                : 'Track who owns competing brands and local police cameras.'}
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs font-medium">
            <Link href="/money#public-records" className="text-civic hover:underline">
              Congress &amp; PACs →
            </Link>
            <Link href="/watch" className="text-ink-dim hover:text-ink hover:underline">
              Check your town →
            </Link>
          </div>
        </div>
      </section>
    </div>
  );
}

export function TodayOverview() {
  const [, today] = useSyncExternalStore(noSubscribe, clientDay, serverDay).split('|');
  const [lens, setLens] = useState<HomeLens>('all');

  const showStocks = lens === 'all' || lens === 'stocks';
  const showPower = lens === 'all' || lens === 'power';

  return (
    <div className="space-y-8">
      <BroadsheetHeader today={today ?? ''} lens={lens} setLens={setLens} />

      {/* Pick Your Rabbit Hole: 3 tactile investigative tracks for Trader, Layman, and Watchdog */}
      <section aria-label="Start an investigation" className="grid grid-cols-1 md:grid-cols-3 gap-4">
        <Link
          href="/calls"
          className="group rounded-md border border-line border-t-2 border-t-accent bg-raised/70 p-4 space-y-2 transition-colors hover:border-line-accent hover:bg-raised"
        >
          <div className="flex items-center justify-between">
            <span className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-accent">
              For Stock Traders
            </span>
            <span className="font-mono text-micro text-ink-mute group-hover:text-accent">→</span>
          </div>
          <h2 className="font-serif text-xl font-normal text-ink leading-snug">
            Where insiders, options, and filings agree
          </h2>
          <p className="text-xs leading-relaxed text-ink-dim">
            Step through today&apos;s strongest bull and bear calls with every receipt side by side.
          </p>
        </Link>

        <Link
          href="/money#public-records"
          className="group rounded-md border border-line border-t-2 border-t-civic bg-raised/70 p-4 space-y-2 transition-colors hover:border-civic/60 hover:bg-raised"
        >
          <div className="flex items-center justify-between">
            <span className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-civic">
              Follow the Money
            </span>
            <span className="font-mono text-micro text-ink-mute group-hover:text-civic">→</span>
          </div>
          <h2 className="font-serif text-xl font-normal text-ink leading-snug">
            Congress trades, PACs, CEO pay &amp; Big-Two owners
          </h2>
          <p className="text-xs leading-relaxed text-ink-dim">
            See who owns competing brands, which lawmakers trade stocks, and which firms run city cameras.
          </p>
        </Link>

        <Link
          href="/intel?view=sim"
          className="group rounded-md border border-line border-t-2 border-t-positive bg-raised/70 p-4 space-y-2 transition-colors hover:border-positive/60 hover:bg-raised"
        >
          <div className="flex items-center justify-between">
            <span className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-positive">
              Shock Lab
            </span>
            <span className="font-mono text-micro text-ink-mute group-hover:text-positive">→</span>
          </div>
          <h2 className="font-serif text-xl font-normal text-ink leading-snug">
            If one port, fab, or strait closes—who gets hit?
          </h2>
          <p className="text-xs leading-relaxed text-ink-dim">
            Simulate 1st- and 2nd-wave supply-chain fallout across energy, semiconductors, and your watchlist.
          </p>
        </Link>
      </section>

      {/* Quiet Quick-Jump Ticker Line */}
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs">
        <span className="font-mono text-micro uppercase tracking-wider text-ink-mute">Jump to</span>
        {POPULAR_JUMP.map((sym) => (
          <Link
            key={sym}
            href={`/stock/${sym}`}
            className="font-mono font-medium text-ink-dim transition-colors hover:text-accent"
          >
            {sym}
          </Link>
        ))}
        <Link href="/morning" className="ml-auto text-ink-dim hover:text-accent">
          Read the morning brief →
        </Link>
      </div>

      {/* Primary Content */}
      {showStocks && <SignalsList />}

      {showPower && <WhoIsWatching />}

      {showStocks && <PortfolioChokepointRadar compact />}

      {showPower && (
        <section className="space-y-4 border-t border-line/60 pt-8">
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <h2 className="font-serif text-2xl font-normal text-ink">
              Follow the money behind everyday brands
            </h2>
            <Link href="/money" className="text-xs font-medium text-civic hover:underline">
              Explore all ownership data →
            </Link>
          </div>
          <div className="grid grid-cols-1 sm:grid-cols-3 gap-6 text-sm">
            <Link href="/money#your-day" className="group space-y-1">
              <div className="font-medium text-ink group-hover:text-civic">Who owns your day? →</div>
              <p className="text-xs leading-relaxed text-ink-dim">
                See which asset managers own the phone, grocery store, and bank you use.
              </p>
            </Link>
            <Link href="/money#rivals" className="group space-y-1">
              <div className="font-medium text-ink group-hover:text-civic">Rivals, same owners →</div>
              <p className="text-xs leading-relaxed text-ink-dim">
                Check how much of Coke vs. Pepsi or NVIDIA vs. AMD is owned by the same funds.
              </p>
            </Link>
            <Link href="/money#surveillance-bridge" className="group space-y-1">
              <div className="font-medium text-ink group-hover:text-civic">Police tech &amp; grades →</div>
              <p className="text-xs leading-relaxed text-ink-dim">
                Compare surveillance stock contracts and grade any police department A to F.
              </p>
            </Link>
          </div>
        </section>
      )}

      {/* Secondary Panels — tucked cleanly out of sight until wanted */}
      {showStocks && (
        <div className="space-y-2 border-t border-line/60 pt-6">
          <Disclosure
            variant="row"
            label="Your watchlist & recent changes"
            hint="Followed tickers and what moved since your last visit"
            storageKey="home:watchlist-changes"
          >
            <div className="grid gap-6 pt-3 lg:grid-cols-[minmax(0,1.6fr)_minmax(16rem,1fr)]">
              <WatchStrip />
              <ChangesDigest />
            </div>
          </Disclosure>
          <Disclosure
            variant="row"
            label="Practice portfolio vs. S&P 500"
            hint="Play back every trade in our live paper-money test"
            storageKey="home:paper-book"
          >
            <BookLead />
          </Disclosure>
          <Disclosure
            variant="row"
            label="Model calls, breadth & headlines"
            hint="Top long/short picks, sector pulse, news movers, and topics"
            storageKey="home:more-markets"
          >
            <div className="space-y-6 pt-3">
              <TopCalls />
              <MarketPulse />
              <RegimeStrip />
              <NewsMovers />
              <SubjectBoard />
            </div>
          </Disclosure>
        </div>
      )}
    </div>
  );
}

export default TodayOverview;
