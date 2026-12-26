'use client';

/**
 * Follow the money: who owns the companies, whether rivals answer to the same
 * owners, which companies live on one customer, and where the same
 * insiders sit. Surveillance contracts and lobbying are on Watchlight.
 *
 * Written for someone who has never read a 13F. Every number is one the
 * gateway measured; every section says where it comes from and what it
 * leaves out, because the point is a wake-up call that survives a fact check.
 */

import OwnershipPanel from './OwnershipPanel';
import { Disclosure } from './ui/Disclosure';
import { WhoOwnsYourDay } from './WhoOwnsYourDay';
import { CopyReceiptButton, type ReceiptPayload } from './ui/CopyReceiptButton';
import { SurveillanceAlphaBridge } from './SurveillanceAlphaBridge';
import { FollowMoneyExpansion } from './PublicDataPack';
import React, { useState } from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import {
  BIG_THREE_IDS,
  ownershipNetwork,
  pctWidth,
  shortName,
  type CrossHolding,
  type HoldersResponse,
  type Interlock,
  type OwnershipOverview,
  type SupplyGroup,
} from '../lib/money';
import { ownershipCounts } from '../lib/today';
import { OwnerField, OwnerKey } from './chart/pieces';
import { POLL } from './ui/DataProvider';
import { Button } from './ui/Button';
import { EmptyState } from './ui/EmptyState';
import { Input } from './ui/Input';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const pct1 = (v: number | null | undefined) => (v == null ? '—' : `${formatNumber(v, { decimals: 1 })}%`);

function Section({ id, title, children, source }: { id: string; title: string; children: React.ReactNode; source: string }) {
  return (
    <section id={id} aria-labelledby={`${id}-h`} className="gutter scroll-mt-4 space-y-8 border-t border-line py-14">
      <h2 id={`${id}-h`} className="title-2 max-w-[18em] text-ink">
        {title}
      </h2>
      {children}
      <p className="max-w-[60em] text-sm text-ink-dim">{source}</p>
    </section>
  );
}

/** What a section shows while its own reading is on the way, or when it did not come: never the words for "there are none". */
function Waiting({ failed, what, onRetry }: { failed: boolean; what: string; onRetry: () => void }) {
  return failed ? <PanelError inline what={what} onRetry={onRetry} /> : <LoadingLines lines={4} label={`Reading ${what}`} />;
}

function Hero({ o }: { o: OwnershipOverview }) {
  const c = o.concentration;
  const counts = ownershipCounts(o);
  if (!counts) {
    return (
      <header className="gutter pb-10 pt-10">
        <h1 className="title-1 max-w-[12em] text-ink">Who owns the companies we track</h1>
        <p className="mt-5 text-ink-dim">Not read: no fund filings are stored yet.</p>
      </header>
    );
  }
  const receipt: ReceiptPayload = {
    kicker: 'WHO OWNS IT · SEC 13F FILINGS',
    headline: `Two firms are the biggest owner of ${counts.share}% of the companies we track.`,
    subtitle: `Vanguard leads ${counts.vanguard} and BlackRock leads ${counts.blackrock} out of ${counts.total} tracked companies.`,
    stats: [
      { label: 'Vanguard #1 owner', value: `${counts.vanguard} companies`, tone: 'civic' },
      { label: 'BlackRock #1 owner', value: `${counts.blackrock} companies`, tone: 'civic' },
      { label: 'Median Big Three stake', value: pct1(c.median_big_three_pct), tone: 'neutral' },
      {
        label: `Companies >= ${formatNumber(c.notable_threshold_pct ?? 15, { decimals: 0 })}% Big Three`,
        value: String(c.notable),
        tone: 'caution',
      },
    ],
    source: 'Sentinel SEC 13F filings /ownership/overview',
  };
  return (
    <header className="gutter pb-14 pt-10">
      <h1 className="title-1 max-w-[13em] text-ink">Two firms are the biggest owner of {counts.share}% of the companies we track</h1>
      <div className="mb-4 mt-10">
        <OwnerField counts={counts} />
      </div>
      <OwnerKey counts={counts} large />
      <div className="mt-8 flex flex-wrap items-end justify-between gap-x-12 gap-y-4">
        <p className="max-w-[42em] text-[20px] leading-[1.45] text-ink">
          One square is one company. BlackRock, Vanguard and State Street hold {pct1(c.median_big_three_pct)} of a typical one, and {formatNumber(c.notable_threshold_pct ?? 15, { decimals: 0 })}% or
          more of {c.notable}. Much of that sits in index funds, including people&apos;s retirement accounts, and these firms usually vote the shares.
        </p>
        <CopyReceiptButton receipt={receipt} />
      </div>
    </header>
  );
}

function OwnerLookup() {
  const [draft, setDraft] = useState('NVDA');
  const [ticker, setTicker] = useState('NVDA');
  const { data, error, isLoading, mutate } = useSWR<HoldersResponse>(
    ticker ? `/ownership/holders/${encodeURIComponent(ticker)}` : null,
    fetcher,
  );
  const holders = (data?.holders ?? []).filter((h) => (h.pct_outstanding ?? 0) > 0).slice(0, 10);
  const max = holders.length ? (holders[0].pct_outstanding ?? 1) : 1;
  return (
    <div className="grid gap-x-16 gap-y-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,2fr)]">
      <form
        className="space-y-3"
        onSubmit={(e) => {
          e.preventDefault();
          setTicker(draft.trim().toUpperCase());
        }}
      >
        <Input label="A company you own, shop at or work for" size="lg" value={draft} onChange={(e) => setDraft(e.target.value)} placeholder="Walmart, AAPL" className="!border-2 !border-ink !bg-page" />
        <Button type="submit" variant="primary" className="min-h-12 w-full">
          Who owns it
        </Button>
      </form>
      {isLoading ? (
        <LoadingLines lines={4} label="Reading 13F filings" />
      ) : error ? (
        <PanelError inline what="the owners" onRetry={() => void mutate()} />
      ) : holders.length === 0 ? (
        <EmptyState
          kind="empty"
          title={`No tracked owners for ${ticker}`}
          detail="We read the filings of 20 of the largest managers. This company is not in their reported holdings, or not in our coverage yet."
        />
      ) : (
        <div className="space-y-5">
          <p className="max-w-[42em]">
            <Link href={`/stock/${encodeURIComponent(data!.ticker)}`} className="prose-link font-semibold">
              {data!.name ?? data!.ticker}
            </Link>
            {data!.name && data!.name !== data!.ticker && ` (${data!.ticker})`}: the {data!.holders.length} tracked institutions that own it hold{' '}
            <b>{pct1(data!.tracked_institutions_pct)}</b> between them, and BlackRock, Vanguard and State Street alone <b>{pct1(data!.big_three_pct)}</b>.
            {data!.holders.length > holders.length && ` The ${holders.length} largest are shown.`}
          </p>
          <Bars rows={holders.map((h) => ({ key: h.filer_id, name: shortName(h.filer), pct: h.pct_outstanding, strong: BIG_THREE_IDS.has(h.filer_id) }))} max={max} />
        </div>
      )}
    </div>
  );
}

/** Names, bars and figures in one column each, so the bars start on the same line. */
function Bars({ rows, max }: { rows: { key: string; name: string; pct: number | null; strong?: boolean }[]; max: number }) {
  return (
    <ul className="space-y-2.5">
      {rows.map((r) => (
        <li key={r.key} className="grid grid-cols-[minmax(0,9.5rem)_minmax(0,1fr)_4rem] items-center gap-3">
          <span className={`truncate ${r.strong ? 'font-semibold' : ''}`} title={r.name}>
            {r.name}
          </span>
          <span className="h-5">
            <span className={`block h-full ${r.strong ? 'bg-accent' : 'bg-tide'}`} style={{ width: pctWidth(r.pct, max) }} />
          </span>
          <span className="text-right font-bold tabular-nums">{pct1(r.pct)}</span>
        </li>
      ))}
    </ul>
  );
}

function Rivals({ rivals }: { rivals: OwnershipOverview['rivals'] }) {
  if (!rivals.length) return <EmptyState kind="empty" title="No rival pairs yet" detail="Holder data for both sides of a pair has not arrived." />;
  return (
    <ul className="grid gap-x-16 md:grid-cols-2">
      {rivals.slice(0, 8).map((r) => (
        <li key={`${r.a}-${r.b}`} className="grid grid-cols-[minmax(0,1fr)_auto] items-baseline gap-x-6 gap-y-1 border-t border-line py-4">
          <span className="text-head font-bold">
            <Link href={`/stock/${encodeURIComponent(r.a)}`} className="hover:underline">
              {r.a_name ?? r.a}
            </Link>{' '}
            <span className="font-normal text-ink-dim">and</span>{' '}
            <Link href={`/stock/${encodeURIComponent(r.b)}`} className="hover:underline">
              {r.b_name ?? r.b}
            </Link>
          </span>
          <span className="text-lead font-bold tabular-nums">{pct1(r.common_pct)}</span>
          <span className="col-span-2 h-3">
            <span className="block h-full bg-accent" style={{ width: pctWidth(r.common_pct) }} />
          </span>
          <span className="col-span-2 text-sm text-ink-dim">
            {r.label}. The same {r.shared_holders} institutions hold this much of each.
          </span>
        </li>
      ))}
    </ul>
  );
}

function Network({ rows }: { rows: CrossHolding[] }) {
  const size = 560;
  const { nodes, edges } = ownershipNetwork(rows, { size });
  if (!nodes.length) return <EmptyState kind="empty" title="No cross-holdings yet" detail="13F filings for the listed managers have not been read." />;
  const strongest = [...rows].sort((a, b) => b.pct - a.pct).slice(0, 5);
  return (
    <div className="grid gap-12 lg:grid-cols-[minmax(0,1.2fr)_minmax(0,1fr)]">
      <div>
        <svg
          viewBox={`0 0 ${size} ${size}`}
          className="mx-auto block w-full max-w-[560px]"
          role="img"
          aria-label={`Who owns whom among ${nodes.length} financial institutions: ${edges.length} stakes`}
        >
          {edges.map((e, i) => (
            <line
              key={i}
              x1={e.from.x}
              y1={e.from.y}
              x2={e.to.x}
              y2={e.to.y}
              stroke={e.mutual ? 'var(--land)' : 'var(--tide)'}
              strokeOpacity={e.mutual ? 1 : 0.6}
              strokeWidth={e.width}
            />
          ))}
          {nodes.map((n) => (
            <g key={n.id}>
              <circle cx={n.x} cy={n.y} r={n.bigThree ? 9 : 6} fill={n.bigThree ? 'var(--band-ink)' : 'var(--tide)'} stroke="var(--band)" strokeWidth={2} />
              <text
                x={n.labelX}
                y={n.labelY + (n.anchor === 'middle' ? (n.y > size / 2 ? 10 : -6) : 0)}
                textAnchor={n.anchor}
                fontSize={14}
                fontWeight={n.bigThree ? 700 : 500}
                fill="var(--band-ink)"
              >
                {n.label}
              </text>
            </g>
          ))}
        </svg>
        <div className="flex flex-wrap gap-x-5 gap-y-1 pt-2 text-sm text-band-dim">
          <span className="flex items-center gap-1.5"><span className="h-1 w-6 bg-land" />They own each other</span>
          <span className="flex items-center gap-1.5"><span className="h-1 w-6 bg-tide" />One owns the other</span>
          <span>Thicker line: bigger stake</span>
        </div>
      </div>
      <ul>
        {strongest.map((r) => (
          <li key={`${r.holder}-${r.held}`} className="border-t border-band-dim/40 py-4">
            <span className="title-3 block tabular-nums">{pct1(r.pct)}</span>
            <span>
              of {shortName(r.held)} belongs to {shortName(r.holder)}
              {r.reverse_pct != null && `, and ${pct1(r.reverse_pct)} of ${shortName(r.holder)} belongs to ${shortName(r.held)}`}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function Dependence({ groups }: { groups: SupplyGroup[] }) {
  const lead = groups.find((g) => g.buyer === 'WMT') ?? groups[0];
  if (!lead) return <EmptyState kind="empty" title="No customer links yet" detail="Annual reports are read as they are filed." />;
  const rest = groups.filter((g) => g !== lead).slice(0, 4);
  return (
    <div className="grid gap-x-16 gap-y-10 lg:grid-cols-[minmax(0,1.3fr)_minmax(0,1fr)]">
      <div className="space-y-5">
        <p className="text-[20px] leading-[1.45]">Share of each company&apos;s sales that goes to {lead.buyer_name}, as each one told the SEC.</p>
        <Bars rows={lead.suppliers.map((s) => ({ key: s.ticker, name: s.name ?? s.ticker, pct: s.pct, strong: true }))} max={Math.max(...lead.suppliers.map((s) => s.pct))} />
      </div>
      <ul>
        {rest.map((g) => (
          <li key={g.buyer} className="border-t border-line py-3">
            <span className="font-bold">{g.buyer_name}</span> buys {g.suppliers.map((s) => `${pct1(s.pct)} of what ${s.name ?? s.ticker} sells`).join(', ')}.
          </li>
        ))}
      </ul>
    </div>
  );
}

function Interlocks({ rows }: { rows: Interlock[] }) {
  const list = rows.slice(0, 8);
  if (!list.length) return <EmptyState kind="empty" title="Nobody at several companies yet" detail="These build up as insider filings arrive." />;
  return (
    <ul className="grid gap-x-16 md:grid-cols-2">
      {list.map((r) => (
        <li key={r.person} className="flex items-baseline justify-between gap-6 border-t border-line py-3">
          <span className="min-w-0">
            <span className="block truncate font-bold">{r.person}</span>
            <span className="text-sm text-ink-dim">
              {r.roles.slice(0, 2).join(', ') || 'Insider'} at {r.companies.slice(0, 8).join(', ')}
              {r.companies.length > 8 ? ` and ${r.companies.length - 8} more` : ''}
            </span>
          </span>
          <span className="shrink-0 text-sm text-ink-dim">
            <b className="text-lead text-ink tabular-nums">{r.companies.length}</b> companies
          </span>
        </li>
      ))}
    </ul>
  );
}

export default function FollowTheMoney() {
  const { data: overview, error, mutate } = useSWR<OwnershipOverview>('/ownership/overview', fetcher, { refreshInterval: POLL.rare });
  const cross = useSWR<CrossHolding[]>('/ownership/cross-holdings', fetcher, { refreshInterval: POLL.rare });
  const supply = useSWR<SupplyGroup[]>('/ownership/supply-chain', fetcher, { refreshInterval: POLL.rare });
  const interlocks = useSWR<Interlock[]>('/ownership/interlocks?limit=8', fetcher, { refreshInterval: POLL.rare });
  const web = cross.data ?? overview?.mutual;

  return (
    <div className="text-ink">
      {overview ? (
        <Hero o={overview} />
      ) : (
        <header className="gutter space-y-6 pb-14 pt-10">
          <h1 className="title-1 max-w-[13em]">{failedWithout(error, overview) ? 'Who owns the companies could not be read' : 'Who owns the companies we track'}</h1>
          <Waiting failed={failedWithout(error, overview)} what="who owns the companies" onRetry={() => void mutate()} />
        </header>
      )}

      <section id="your-day" aria-labelledby="your-day-h" className="gutter scroll-mt-4 bg-land py-14 text-ink">
        <h2 id="your-day-h" className="title-2 mb-8">
          Who owns your day?
        </h2>
        <WhoOwnsYourDay />
      </section>

      <section id="lookup" aria-labelledby="lookup-h" className="gutter scroll-mt-4 space-y-8 py-14">
        <h2 id="lookup-h" className="title-2">
          Look up any company
        </h2>
        <OwnerLookup />
        <p className="max-w-[60em] text-sm text-ink-dim">
          From the 13F filings of 20 of the largest managers, which run up to 45 days behind. They list bought shares only, so the real figure is higher.
        </p>
      </section>

      <Section
        id="customers"
        title="Some companies live on one customer"
        source="Customers each company names in its annual report (10-K). The SEC requires any customer above 10% of sales. Combined figures are left out."
      >
        {supply.data ? <Dependence groups={supply.data} /> : <Waiting failed={failedWithout(supply.error, supply.data)} what="the customer links" onRetry={() => void supply.mutate()} />}
      </Section>

      <Section id="rivals" title="Companies that compete have the same owners" source="The stake the same institutions hold in both companies, summed over every shared holder.">
        {overview ? <Rivals rivals={overview.rivals} /> : <Waiting failed={failedWithout(error, overview)} what="the rival pairs" onRetry={() => void mutate()} />}
      </Section>

      <section id="web" aria-labelledby="web-h" className="on-band gutter scroll-mt-4 space-y-8 bg-band py-14 text-band-ink">
        <h2 id="web-h" className="title-2 max-w-[18em]">
          The firms that own the market own each other too
        </h2>
        {web ? (
          <Network rows={web} />
        ) : (
          <div className="[&_*]:!text-inherit">
            <Waiting failed={failedWithout(cross.error, cross.data)} what="the stakes between the firms" onRetry={() => void cross.mutate()} />
          </div>
        )}
        <p className="text-sm text-band-dim">13F stakes between listed financial institutions.</p>
      </section>

      <Section id="boards" title="The same names sit in many boardrooms" source="SEC Form 4: one person or fund reporting as an insider (director, officer or 10% owner) at several companies. Builds up as filings arrive.">
        {interlocks.data ? <Interlocks rows={interlocks.data} /> : <Waiting failed={failedWithout(interlocks.error, interlocks.data)} what="insiders at several companies" onRetry={() => void interlocks.mutate()} />}
      </Section>

      <Section
        id="public-records"
        title="What Congress trades, and who pays whom"
        source="House Clerk STOCK Act filings, OpenFEC, DOJ FARA, city checkbooks, MuckRock, SEC DEF 14A, CFPB, NHTSA, openFDA, EPA ECHO, OSHA and ProPublica's IRS 990s."
      >
        <FollowMoneyExpansion />
      </Section>

      <Section
        id="surveillance-bridge"
        title="Listed companies that sell to the police"
        source="EFF Atlas of Surveillance, USAspending federal awards, SEC and Senate lobbying disclosures, and PACER civil-rights dockets."
      >
        <SurveillanceAlphaBridge />
        <p>
          The contracts themselves, and what these companies spend on lobbying, are on{' '}
          <Link href="/watch#money" className="prose-link">
            Your town
          </Link>
          .
        </p>
      </Section>

      <section aria-label="Dig into one company" className="gutter border-t border-line py-10">
        <Disclosure variant="row" label="Dig into one company" hint="shared owners of two stocks, a fund's holdings, federal contracts" storageKey="money:dig">
          <OwnershipPanel />
        </Disclosure>
      </section>
    </div>
  );
}
