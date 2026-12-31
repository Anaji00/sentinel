'use client';

/**
 * The company page above the detail: the name and price, one sentence on which way the evidence leans, the signals in three
 * columns (up, down, not read) and who owns the shares. A solid block is a signal that was tested or backed by research; an
 * outlined one is published and not tested here. Sources that are frozen or read in part are listed, never counted as calm.
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { barLabel } from '../lib/candles';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatNumber, securityName } from '../lib/format';
import { rankWords } from '../lib/ideas';
import { shortName, type HoldersResponse } from '../lib/money';
import { unreadSources, type SourceGapsResponse } from '../lib/sourceGaps';
import { lanes, STATUS_WORD, tugSentence, type TugSignal } from '../lib/tug';
import { Band } from './chart/pieces';
import { FollowButton, HeroPrice, type StockHead } from './TickerHero';
import { StartCaseButton } from './StartCaseButton';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const useSignals = (ticker: string) => useSWR<{ signals?: TugSignal[] }>(`/signals/matrix/${encodeURIComponent(ticker)}`, fetcher);
const useHolders = (ticker: string) => useSWR<HoldersResponse>(`/ownership/holders/${encodeURIComponent(ticker)}`, fetcher);

/** Filings write names in capitals ("MICRON TECHNOLOGY INC"); the page's largest words should not shout. */
export function companyName(raw: string | null | undefined): string {
  if (!raw) return '';
  const cased = /[a-z]/.test(raw) ? raw : raw.toLowerCase().replace(/(^|[\s&.-])([a-z])/g, (_, gap: string, c: string) => gap + c.toUpperCase());
  return shortName(securityName(cased));
}

export function StockTop({ ticker, head }: { ticker: string; head: StockHead }) {
  const { data: signals, error } = useSignals(ticker);
  const { data: holders } = useHolders(ticker);
  const { last, change, quarter, caption, following, toggleFollow, entry, model, scoresStale } = head;
  const name = companyName(head.name ?? holders?.name) || ticker;
  const horizon = model.data?.horizon_days ?? 21;
  return (
    <header className="gutter pt-9">
      <div className="grid items-end gap-x-12 gap-y-5 md:grid-cols-[minmax(0,1fr)_auto]">
        <div className="min-w-0">
          <h1 className={`title-1 break-words ${name.length > 16 ? '!text-[clamp(38px,5vw,72px)]' : ''}`}>{name}</h1>
          <div className="mt-3 flex flex-wrap items-center gap-3">
            {name !== ticker && <span className="text-lg font-semibold text-ink-dim">{ticker}</span>}
            {toggleFollow && <FollowButton on={following} onClick={toggleFollow} />}
            <StartCaseButton
              subject={ticker}
              kind="stock"
              defaultTitle={`${ticker} (${name}) investigation`}
              linkedEntities={[ticker]}
              tags={['stock', ticker.toLowerCase()]}
            />
          </div>
        </div>
        <div className="md:max-w-[22rem] md:text-right">
          <HeroPrice last={last} className="title-1 !text-[clamp(40px,4.6vw,66px)]" />
          <p className="mt-2 text-lg font-bold tabular-nums">
            {change != null && (
              <span className={change >= 0 ? 'text-positive' : 'text-negative'}>
                {change >= 0 ? '▲ ' : '▼ '}
                {formatNumber(Math.abs(change), { decimals: 2 })}%
              </span>
            )}
            {quarter != null && (
              <span className="ml-4 font-medium text-ink-dim">
                {quarter >= 0 ? 'up' : 'down'} {formatNumber(Math.abs(quarter), { decimals: 1 })}% in three months
              </span>
            )}
          </p>
          <p className="mt-1 text-sm text-ink-dim">{caption ?? (last == null ? 'No price has been read yet.' : ABSENT)}</p>
        </div>
      </div>
      <p className="mt-6 max-w-[38em] text-[22px] leading-[1.4]">
        {signals ? tugSentence(lanes(signals.signals)) : failedWithout(error, signals) ? 'The signals could not be read, so there is no lean to show.' : 'Reading the signals.'}
        {entry && !scoresStale && (
          <>
            {' '}
            Our model puts it in the {rankWords(entry.percentile).toLowerCase()} of stocks for the next {horizon} trading days
            {model.data?.validated ? '.' : ', and that model is still being tested.'}
          </>
        )}
      </p>
    </header>
  );
}

const SHOWN = 4;

function Column({ title, tone, signals }: { title: string; tone: 'up' | 'down'; signals: TugSignal[] }) {
  const [all, setAll] = React.useState(false);
  const list = all ? signals : signals.slice(0, SHOWN);
  const fill = tone === 'up' ? 'border-positive bg-positive' : 'border-negative bg-negative';
  return (
    <div className="min-w-0">
      <div aria-hidden="true" className="flex h-3.5 gap-1">
        {signals.map((s) => (
          <span key={`${s.group}|${s.name}`} className={`h-full max-w-24 flex-1 border-2 ${fill} ${s.status === 'published' ? '!bg-transparent' : ''}`} />
        ))}
      </div>
      <h2 className="title-2 mt-4 !text-[34px]">{title}</h2>
      <ul className="ruled mt-2">
        {list.map((s) => (
          <li key={`${s.group}|${s.name}`} className="py-3">
            <p className="text-lg font-semibold leading-snug">
              {s.label ?? s.name.replace(/_/g, ' ')}
              {(s.shown ?? s.display) && <span className="font-medium text-ink-dim"> {s.shown ?? s.display}</span>}
            </p>
            {(s.plain || s.note) && <p className="mt-0.5 leading-snug">{s.plain || s.note}</p>}
            <p className="mt-1 text-sm text-ink-dim">
              {STATUS_WORD[s.status]}
              {s.source ? `. ${s.source}` : ''}
              {s.as_of ? `, ${s.as_of === 'live' ? 'live' : barLabel(`${s.as_of.slice(0, 10)}T00:00:00Z`, '1d')}` : ''}
            </p>
          </li>
        ))}
      </ul>
      {signals.length > SHOWN && (
        <Button variant="link" onClick={() => setAll((v) => !v)} className="prose-link mt-1">
          {all ? 'Show fewer' : `Show all ${signals.length}`}
        </Button>
      )}
    </div>
  );
}

export function SignalColumns({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSignals(ticker);
  const gaps = useSWR<SourceGapsResponse>('/stocks/source-gaps', fetcher, { refreshInterval: POLL.slow });
  const rows = lanes(data?.signals);
  const up = rows.flatMap((r) => r.up);
  const down = rows.flatMap((r) => r.down);
  const unread = unreadSources(gaps.data);
  const gapsFailed = failedWithout(gaps.error, gaps.data);
  return (
    <section aria-label="Signals pulling each way" className="gutter pt-12">
      {failedWithout(error, data) ? (
        <PanelError what={`the signals for ${ticker}`} onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={4} label={`Reading ${ticker}'s signals`} />
      ) : (
        <div className="grid gap-x-14 gap-y-10 md:grid-cols-3">
          <Column title={up.length ? `${up.length} ${up.length === 1 ? 'signal' : 'signals'} up` : 'None up'} tone="up" signals={up} />
          <Column title={down.length ? `${down.length} ${down.length === 1 ? 'signal' : 'signals'} down` : 'None down'} tone="down" signals={down} />
          <div className="min-w-0">
            <div aria-hidden="true" className="unsurveyed h-3.5 border border-line" />
            <h2 className="title-2 mt-4 !text-[34px]">Not fully read</h2>
            {gapsFailed ? (
              <p className="mt-3">We could not check which sources were read in full.</p>
            ) : !gaps.data ? (
              <LoadingLines lines={2} label="Checking the sources" />
            ) : (
              <>
                {unread.length > 0 ? (
                  <ul className="ruled mt-2">
                    {unread.slice(0, 5).map((u) => (
                      <li key={u.source} className="py-3">
                        <p className="text-lg font-semibold leading-snug">{u.source}</p>
                        <p className="text-sm text-ink-dim">{u.why}</p>
                      </li>
                    ))}
                  </ul>
                ) : (
                  <p className="mt-3">
                    {gaps.data.report === false ? 'The daily report on each source could not be read, so late feeds are not named.' : 'Every source that reports how much it read is up to date.'}
                  </p>
                )}
                {unread.length > 5 && <p className="mt-2 text-sm text-ink-dim">And {unread.length - 5} more, named beside the sections they affect.</p>}
              </>
            )}
          </div>
        </div>
      )}
      {up.length + down.length > 0 && (
        <p className="mt-6 max-w-[60em] text-sm text-ink-dim">
          Solid blocks were tested here or are backed by research. Outlined ones are published and not tested here. Signals from the same kind of data move together, so
          they are not separate proof.
        </p>
      )}
    </section>
  );
}

const quarterEnd = (period: string) => new Date(`${period.slice(0, 10)}T00:00:00Z`).toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' });

/** The quarter each holder's figure is from: one date when they agree, otherwise the common one and each exception by name. */
export function filingDates(holders: { filer: string; period: string }[]): string {
  const newest = holders.map((h) => h.period.slice(0, 10)).sort().at(-1);
  if (!newest) return 'The filings carry no date.';
  const late = holders.filter((h) => h.period.slice(0, 10) !== newest);
  if (!late.length) return `Holdings as of ${quarterEnd(newest)}.`;
  const names = late.map((h) => `${shortName(h.filer)} (${h.period ? quarterEnd(h.period) : 'no date'})`).join(', ');
  return `Holdings as of ${quarterEnd(newest)}, except older filings from ${names}.`;
}

/** Who holds the shares, as bars, on the deep band. Nothing is drawn until the filings answer. */
export function OwnersBand({ ticker }: { ticker: string }) {
  const { data, error } = useHolders(ticker);
  const top = (data?.holders ?? []).filter((h) => (h.pct_outstanding ?? 0) > 0).slice(0, 6);
  if (failedWithout(error, data)) {
    return (
      <div className="gutter pt-12">
        <PanelError what={`who owns ${ticker}`} />
      </div>
    );
  }
  if (!data || top.length === 0) return null;
  const max = Math.max(...top.map((h) => h.pct_outstanding ?? 0));
  return (
    <Band className="mt-14">
      <div className="grid items-start gap-x-16 gap-y-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)]">
        <div>
          <h2 className="title-2">
            {shortName(top[0].filer)} holds the most, {formatNumber(top[0].pct_outstanding, { decimals: 1 })}%
          </h2>
          <p className="mt-4 max-w-[30em] text-lg leading-snug">
            BlackRock, Vanguard and State Street together hold {formatNumber(data.big_three_pct, { decimals: 1 })}%. Much of that is index-fund money, including people&apos;s
            retirement accounts.
          </p>
          <p className="mt-4">
            <Link href="/money#lookup" className="prose-link">
              See who owns everything else
            </Link>
          </p>
        </div>
        <div>
          <ul className="space-y-3">
            {top.map((h) => (
              <li key={h.filer_id} className="grid grid-cols-[minmax(0,9.5rem)_minmax(0,1fr)_3.5rem] items-center gap-3">
                <span className="truncate font-semibold" title={h.filer}>
                  {shortName(h.filer)}
                </span>
                <span className="h-7">
                  <span className="block h-full bg-tide" style={{ width: `${((h.pct_outstanding ?? 0) / max) * 100}%` }} />
                </span>
                <span className="text-right text-lg font-bold tabular-nums">{formatNumber(h.pct_outstanding, { decimals: 1 })}%</span>
              </li>
            ))}
          </ul>
          <p className="mt-4 text-sm text-band-dim">
            Share of the company held. From SEC fund filings, which arrive up to 45 days after the quarter ends and leave out founders and insiders. {filingDates(top)}
          </p>
        </div>
      </div>
    </Band>
  );
}
