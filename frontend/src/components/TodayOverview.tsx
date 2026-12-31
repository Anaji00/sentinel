'use client';

/**
 * Today: one story followed from a place in the world to what it touches, then who owns the market, the reader's own
 * town, the stocks that moved, and an honest list of what could not be seen. Every figure on it arrived in a reading;
 * the sentences are built in lib/today.ts and lib/situation.ts, where they are tested.
 */

import React, { useState } from 'react';
import Link from 'next/link';
import { useRouter } from 'next/navigation';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, securityName } from '../lib/format';
import { modelDataNote } from '../lib/headlines';
import { VERDICT_WORDS, type MapLayersResponse, type PlaceCard, type PlacePage } from '../lib/places';
import { disruptionLine, readSituation, trafficLine, type SituationSnapshot, type SituationView } from '../lib/situation';
import { closesKey, type Closes } from '../lib/spark';
import { attackSentence, chainSteps, leadPlace, leadTitle, ownershipCounts, SHORT_NAME, unseenToday } from '../lib/today';
import { usePreferences } from '../lib/preferences';
import ChangesDigest from './ChangesDigest';
import WatchStrip from './WatchStrip';
import { Band, OwnerField, OwnerKey, Unsurveyed } from './chart/pieces';
import { LeadChart } from './today/LeadChart';
import { POLL } from './ui/DataProvider';
import { Disclosure } from './ui/Disclosure';
import { Input } from './ui/Input';
import { InlineSpark } from './ui/InlineSpark';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

interface BoardRow {
  ticker: string;
  name: string | null;
  confidence?: 'higher' | 'moderate' | 'low' | 'none';
  lean: number;
  /** Daily return arrives as a decimal ratio (0.04 = +4.0%). */
  ret_1d: number | null;
  why?: string;
}

/** "+1.23%" / "-0.40%"; absent when the figure is. */
export function signedPct(v: number | null | undefined, digits = 2): string {
  if (v == null || !Number.isFinite(v)) return ABSENT;
  return `${v >= 0 ? '+' : ''}${v.toFixed(digits)}%`;
}

export function postureHeadline(v: SituationView): string {
  switch (v.posture) {
    case 'CALM':
      return 'Markets calm';
    case 'GUARDED':
      return 'Watchful';
    case 'ELEVATED':
      return 'Elevated risk';
    case null:
      return v.state === 'loading' ? 'Checking…' : v.state === 'failed' ? 'Could not be read' : 'Not enough data to say';
    default:
      return 'High alert';
  }
}

function Move({ ratio }: { ratio: number | null }) {
  if (ratio == null || !Number.isFinite(ratio)) return <span className="text-ink-dim">{ABSENT}</span>;
  const pct = ratio * 100;
  return (
    <span className={`whitespace-nowrap font-bold tabular-nums ${pct > 0 ? 'text-positive' : pct < 0 ? 'text-negative' : 'text-ink-dim'}`}>
      {pct > 0 ? '▲' : pct < 0 ? '▼' : ''} {Math.abs(pct).toFixed(1)}%
    </span>
  );
}

/** The other waters, one word each. */
function Waters({ cards, lead }: { cards: PlaceCard[]; lead: string }) {
  const rest = cards.filter((c) => c.key !== lead);
  if (!rest.length) return null;
  return (
    <nav aria-label="The other waters" className="gutter grid grid-cols-2 gap-x-8 gap-y-4 border-t border-line py-5 lg:grid-cols-4">
      {rest.map((c) => (
        <Link key={c.key} href={`/places/${c.key}`} className="group">
          <span className="block text-sm text-ink-dim group-hover:underline">{c.name}</span>
          <span className={`block text-lead font-bold leading-tight [font-stretch:85%] ${VERDICT_WORDS[c.verdict].tone}`}>{VERDICT_WORDS[c.verdict].word}</span>
        </Link>
      ))}
    </nav>
  );
}

function Lead({ cards, failed, onRetry, situation }: { cards: PlaceCard[] | undefined; failed: boolean; onRetry: () => void; situation: SituationView }) {
  const lead = cards ? leadPlace(cards) : null;
  const key = lead?.key ?? 'hormuz';
  const { data: place } = useSWR<PlacePage>(lead ? `/places/${lead.key}` : null, fetcher, { refreshInterval: POLL.rare });
  const here = place && place.key === lead?.key ? place : undefined;
  const attacks = here ? attackSentence(here) : null;
  const counted = (lead?.counts ?? []).filter((c) => c.fresh && c.per_day !== null);
  return (
    <>
      <section aria-labelledby="lead">
        <LeadChart placeKey={key} place={here}>
          <h1 id="lead" className="title-1 !text-[clamp(38px,5.8vw,86px)] text-ink">
            {lead ? leadTitle(lead) : failed ? 'The straits could not be read' : 'Reading the straits'}
          </h1>
        </LeadChart>
        <div className="gutter grid gap-x-12 gap-y-4 pb-8 pt-6 md:grid-cols-2">
          {failed ? (
            <PanelError what="the straits" onRetry={onRetry} />
          ) : !lead ? (
            <LoadingLines lines={3} label="Reading the straits" />
          ) : (
            <>
              <p className="max-w-[34em] text-[20px] leading-[1.45] text-ink">
                {lead.headline} {attacks}
              </p>
              <div className="max-w-[36em] space-y-2 text-ink-dim">
                {counted.length > 1 && (
                  <p>
                    Counts differ, because each one misses ships that switch off their signal: {counted.map((c) => `${c.label} saw ${Math.round(c.per_day ?? 0)} a day`).join(', ')}.
                  </p>
                )}
                {counted.length === 1 && <p>Only {counted[0].label} could be counted this week. It misses ships that switch off their signal.</p>}
                <p>
                  {disruptionLine(situation)}. {trafficLine(situation)}{' '}
                  <Link href={`/places/${lead.key}`} className="prose-link">
                    Open the {(SHORT_NAME[lead.key] ?? lead.name).replace(/^The /, '')} page
                  </Link>
                </p>
              </div>
            </>
          )}
        </div>
      </section>
      {cards && lead && <Waters cards={cards} lead={lead.key} />}
      {here?.prices && <Chain place={here} />}
    </>
  );
}

function Chain({ place }: { place: PlacePage }) {
  return (
    <Band>
      <h2 className="title-2">Follow it from the strait to your pump</h2>
      <ol className="mt-9 grid gap-y-8 sm:grid-cols-2 lg:grid-cols-4">
        {chainSteps(place).map((s) => (
          <li key={s.words} className={`relative border-t-4 pr-6 pt-5 ${s.figure ? 'border-solid border-tide' : 'border-dotted border-band-dim'}`}>
            <span aria-hidden="true" className={`absolute -top-[11px] left-0 h-[18px] w-[18px] rounded-full border-4 border-band ${s.figure ? 'bg-band-ink' : 'bg-band-dim'}`} />
            <div className="title-2 !text-[clamp(36px,3.9vw,56px)] ![font-stretch:78%]">{s.figure ?? 'Not read'}</div>
            <p className="mt-2.5 max-w-[17em] leading-snug">{s.words}</p>
            <p className="mt-1.5 text-xs text-band-dim">{s.source}</p>
          </li>
        ))}
      </ol>
      <p className="mt-6 text-sm text-band-dim">These moved over the same months. That is not proof that one caused the next.</p>
    </Band>
  );
}

function Owners() {
  const { data, error, mutate } = useSWR<Parameters<typeof ownershipCounts>[0]>('/ownership/overview', fetcher);
  const counts = ownershipCounts(data);
  return (
    <div className="min-w-0 flex-[999_1_600px]">
      <h2 className="title-2 max-w-[15em]">
        {counts ? `Two firms are the biggest owner of ${counts.share}% of the companies we track` : 'Who owns the companies we track'}
      </h2>
      {counts ? (
        <>
          <div className="mb-3.5 mt-7">
            <OwnerField counts={counts} />
          </div>
          <OwnerKey counts={counts} />
          <p className="mt-4 max-w-[40em] text-ink-dim">
            One square is one company, from the funds&apos; own filings, which run up to 45 days behind. Much of this sits in index funds, including retirement accounts.{' '}
            <Link href="/money" className="prose-link">
              See who owns the brands you use
            </Link>
          </p>
        </>
      ) : failedWithout(error, data) ? (
        <div className="mt-6">
          <PanelError inline what="who owns the companies" onRetry={() => void mutate()} />
        </div>
      ) : data ? (
        <p className="mt-6 text-ink-dim">Not read: no fund filings are stored yet.</p>
      ) : (
        <LoadingLines lines={4} label="Reading fund filings" />
      )}
    </div>
  );
}

function TownLookup() {
  const router = useRouter();
  const [town, setTown] = useState('');
  return (
    <div className="min-w-0 flex-[1_1_320px] self-start bg-land px-6 pb-8 pt-7 sm:px-8">
      <h2 className="title-2 !text-[clamp(28px,2.8vw,38px)]">What watches your town?</h2>
      <p className="mb-5 mt-3.5 max-w-[26em]">Plate readers, police drones, the companies paid to run them, and the rule that covers them.</p>
      <form
        role="search"
        className="flex flex-col gap-3"
        onSubmit={(e) => {
          e.preventDefault();
          const q = town.trim();
          router.push(q ? `/watch?town=${encodeURIComponent(q)}` : '/watch');
        }}
      >
        <Input
          label="Town, county or police department"
          type="text"
          autoComplete="off"
          value={town}
          onChange={(e) => setTown(e.target.value)}
          size="lg"
          className="!border-2 !border-ink !bg-page"
        />
        <button type="submit" className="min-h-12 cursor-pointer bg-ink text-base font-bold text-page hover:bg-accent">
          Look it up
        </button>
      </form>
    </div>
  );
}

function Stocks() {
  const { prefs } = usePreferences();
  const followedCount = prefs?.tickers?.length ?? 0;
  const { data, error, mutate } = useSWR<{ board: BoardRow[]; model_as_of?: string | null }>('/signals/matrix', fetcher);
  const rows = React.useMemo(
    () =>
      (data?.board ?? [])
        .filter((r) => (r.confidence === 'higher' || r.confidence === 'moderate') && r.ret_1d != null)
        .sort((a, b) => Math.abs(b.ret_1d ?? 0) - Math.abs(a.ret_1d ?? 0))
        .slice(0, 6),
    [data],
  );
  const closes = useSWR<Closes>(closesKey(rows.map((r) => r.ticker)), fetcher, { revalidateOnFocus: false, shouldRetryOnError: false });
  return (
    <section aria-labelledby="movers" className="gutter pb-16">
      <div className="flex flex-wrap items-baseline justify-between gap-x-8 gap-y-2 border-t-[3px] border-ink pt-4">
        <h2 id="movers" className="title-2 !text-[clamp(26px,2.6vw,36px)]">
          Stocks that moved with something behind them
        </h2>
        <Link href="/calls" className="prose-link text-sm">
          All stock signals
        </Link>
      </div>
      {!data ? (
        <div className="mt-5">
          {failedWithout(error, data) ? <PanelError inline what="today's stock signals" onRetry={() => void mutate()} /> : <LoadingLines lines={5} label="Reading stock signals" />}
        </div>
      ) : rows.length === 0 ? (
        <p className="mt-5 text-ink-dim">No stock has signals that agree today.</p>
      ) : (
        <ul className="ruled mt-3">
          {rows.map((r) => (
            <li key={r.ticker}>
              <Link
                href={`/stock/${encodeURIComponent(r.ticker)}`}
                className="group grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-5 gap-y-1 py-3.5 md:grid-cols-[minmax(0,1.1fr)_6rem_12rem_minmax(0,1.6fr)]"
              >
                <span className="min-w-0 font-bold group-hover:underline">
                  {r.name ? securityName(r.name) : r.ticker} <span className="font-medium text-ink-dim">{r.ticker}</span>
                </span>
                <Move ratio={r.ret_1d} />
                <span className="hidden md:block">
                  <InlineSpark closes={closes.data?.[r.ticker]} w={170} h={34} />
                </span>
                <span className="col-span-2 text-ink-dim md:col-span-1 md:text-ink">
                  {r.why || (r.lean > 0 ? 'The evidence leans up' : r.lean < 0 ? 'The evidence leans down' : 'The evidence is balanced')}
                </span>
              </Link>
            </li>
          ))}
        </ul>
      )}
      {data && rows.length > 0 && (
        <p className="mt-3 text-sm text-ink-dim">
          Today&apos;s move, then 60 days of closing prices, then what Sentinel holds on it. {modelDataNote(data.model_as_of, new Date()).trim()}
        </p>
      )}
      <div className="mt-8">
        <Disclosure
          variant="row"
          label="Your stocks, and what changed since you were last here"
          hint={followedCount > 0 ? `${followedCount} followed stock${followedCount === 1 ? '' : 's'}` : 'Follow stocks to track changes'}
          defaultOpen={followedCount > 0}
          storageKey="home:watchlist-changes"
        >
          <div className="grid gap-8 pt-3 lg:grid-cols-[minmax(0,1.6fr)_minmax(16rem,1fr)]">
            <WatchStrip />
            <ChangesDigest />
          </div>
        </Disclosure>
      </div>
    </section>
  );
}

export function TodayOverview() {
  const places = useSWR<PlaceCard[]>('/places', fetcher, { refreshInterval: POLL.rare });
  const layers = useSWR<MapLayersResponse>('/places/map', fetcher, { refreshInterval: POLL.rare });
  const sit = useSWR<SituationSnapshot>('/intel/situation-room', fetcher);
  const situation = readSituation(sit.data, sit.error);
  const cardsFailed = failedWithout(places.error, places.data);
  const layersFailed = failedWithout(layers.error, layers.data);
  const unseen = unseenToday({ layers: layers.data, layersFailed, cards: places.data, cardsFailed, situation });
  const checking = (!places.data && !cardsFailed) || (!layers.data && !layersFailed) || situation.state === 'loading';
  return (
    <div className="text-ink">
      <Lead cards={places.data} failed={cardsFailed} onRetry={() => void places.mutate()} situation={situation} />
      <div className="gutter flex flex-wrap gap-x-[72px] gap-y-12 py-16">
        <Owners />
        <TownLookup />
      </div>
      <Stocks />
      <Unsurveyed
        title="What we couldn’t see today"
        items={unseen}
        note={checking ? 'Still checking the other sources.' : unseen.length === 0 ? 'Every source this page uses answered. Ships that switch off their signal are still missing from every count.' : null}
      />
    </div>
  );
}

export default TodayOverview;
