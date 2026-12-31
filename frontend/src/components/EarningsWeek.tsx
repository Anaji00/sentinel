'use client';

/**
 * Companies reporting results in the next seven days, soonest first and larger companies first within a day. Only dates
 * the company or its data vendor has listed appear here; dates guessed from the last report stay on the stock page,
 * marked as expected.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { barLabel } from '../lib/candles';
import { formatCurrency } from '../lib/format';
import { groupByDate, hourWords, type EarningsCalendar, type EarningsRow } from '../lib/digest';
import { usePreferences } from '../lib/preferences';
import { bigMoney } from '../lib/snapshot';
import { StockLink } from './StockDrawer';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { ExpandableList } from './ui/ExpandableList';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';
import { beatMarks, type Beats } from '../lib/story';

const MARK_WORD = { beat: 'beat', miss: 'missed', flat: 'matched', unknown: 'unknown' } as const;

/** The last four quarters against estimates, oldest on the left: diverging bars scaled by surprise %, plus latest %. */
function BeatMarks({ rows }: { rows: Beats['beats'][string] | undefined }) {
  const ordered = (rows ?? []).slice(0, 4).reverse();
  const marks = beatMarks(rows).reverse();
  if (marks.length === 0) return null;
  const latest = (rows ?? [])[0]?.surprise_pct;
  const maxAbs = Math.max(
    5,
    ...ordered.map((r) => (r.surprise_pct != null && Number.isFinite(r.surprise_pct) ? Math.abs(r.surprise_pct) : 0)),
  );
  const title = `Last ${marks.length} quarters against estimates, oldest first: ${ordered
    .map((r, i) => {
      const pct = r.surprise_pct;
      return pct != null && Number.isFinite(pct) ? `${pct >= 0 ? '+' : ''}${pct.toFixed(1)}%` : MARK_WORD[marks[i] ?? 'unknown'];
    })
    .join(', ')}`;
  return (
    <span className="ml-1.5 inline-flex items-center gap-1 align-middle" title={title}>
      <span className="inline-flex h-4 items-center gap-0.5" aria-hidden="true">
        {marks.map((m, i) => {
          const pct = ordered[i]?.surprise_pct;
          const mag = pct != null && Number.isFinite(pct) ? Math.max(25, Math.min(100, Math.round((Math.abs(pct) / maxAbs) * 100))) : 45;
          if (m === 'beat') {
            return (
              <span key={i} className="inline-flex h-4 w-1.5 flex-col justify-start">
                <span className="mt-auto block w-full rounded-t-[1px] bg-positive" style={{ height: `${Math.round(mag / 2)}%` }} />
                <span className="block h-1/2 w-full border-t border-line" />
              </span>
            );
          }
          if (m === 'miss') {
            return (
              <span key={i} className="inline-flex h-4 w-1.5 flex-col justify-end">
                <span className="block h-1/2 w-full border-b border-line" />
                <span className="mb-auto block w-full rounded-b-[1px] bg-negative" style={{ height: `${Math.round(mag / 2)}%` }} />
              </span>
            );
          }
          return (
            <span key={i} className="inline-flex h-4 w-1.5 items-center">
              <span className={`block h-1 w-full rounded-[1px] ${m === 'flat' ? 'bg-ink-mute' : 'border border-line'}`} />
            </span>
          );
        })}
      </span>
      {latest != null && Number.isFinite(latest) ? (
        <span className={`font-mono text-micro tabular-nums ${latest > 0 ? 'text-positive' : latest < 0 ? 'text-negative' : 'text-ink-mute'}`}>
          {latest > 0 ? '+' : ''}
          {latest.toFixed(1)}%
        </span>
      ) : null}
    </span>
  );
}

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

export default function EarningsWeek() {
  const { prefs } = usePreferences();
  const followed = React.useMemo(() => (prefs?.tickers ?? []).slice(0, 40), [prefs?.tickers]);
  const [scope, setScope] = React.useState<'all' | 'mine'>('all');
  const activeScope = scope === 'mine' && followed.length > 0 ? 'mine' : 'all';
  const key =
    activeScope === 'mine'
      ? `/calendar/earnings?days=7&tickers=${encodeURIComponent(followed.join(','))}&limit=60`
      : '/calendar/earnings?days=7&min_cap=10000000000&limit=60';
  const { data, error } = useSWR<EarningsCalendar>(key, fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false });
  const days = groupByDate(data?.rows);
  const tickers = [...new Set((data?.rows ?? []).map((r) => r.ticker))].slice(0, 60).sort();
  const { data: beats } = useSWR<Beats>(tickers.length ? `/stocks/beats?tickers=${tickers.join(',')}` : null, fetcher, { revalidateOnFocus: false });
  return (
    <section aria-label="Companies reporting this week" className="space-y-2 border-t border-line py-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="title-3 text-ink">Reporting results this week</h2>
        {followed.length > 0 && (
          <div className="flex items-center gap-1" role="group" aria-label="Earnings scope">
            <Button variant="ghost" size="sm" pressed={activeScope === 'all'} onClick={() => setScope('all')}>
              All $10B+
            </Button>
            <Button variant="ghost" size="sm" pressed={activeScope === 'mine'} onClick={() => setScope('mine')}>
              My stocks ({followed.length})
            </Button>
          </div>
        )}
      </div>
      {failedWithout(error, data) ? (
        <PanelError what="the earnings calendar" inline />
      ) : !data ? (
        <LoadingLines lines={3} label="Loading the earnings calendar" />
      ) : days.length === 0 ? (
        <p role="status" className="text-xs text-ink-mute">
          {activeScope === 'mine'
            ? 'None of your followed stocks have a listed reporting date in the next seven days.'
            : 'No listed reporting dates in the next seven days for companies worth $10 billion or more.'}
        </p>
      ) : (
        <div className="grid gap-x-8 gap-y-3 md:grid-cols-2">
          {days.map((d) => (
            <div key={d.date} className="space-y-1">
              <h3 className="text-head font-bold leading-tight text-ink">{day(d.date)}</h3>
              <ExpandableList<EarningsRow>
                items={d.rows}
                initialCount={8}
                itemLabel="companies"
                listClassName="space-y-1"
                itemKey={(r) => `${r.ticker}-${r.date}`}
                renderItem={(r) => {
                  const rev = bigMoney(r.revenue_estimate);
                  const cap = bigMoney(r.market_cap);
                  return (
                    <div className="flex items-baseline justify-between gap-2 text-xs">
                      <span className="min-w-0 truncate">
                        <StockLink ticker={r.ticker} className="font-mono font-semibold text-ink hover:text-accent" />
                        <BeatMarks rows={beats?.beats[r.ticker]} />
                        <span className="text-ink-mute"> {hourWords(r.hour)}</span>
                      </span>
                      <span className="shrink-0 font-mono text-micro tabular-nums text-ink-mute" title="Expected profit per share, expected revenue, and company size">
                        {r.eps_estimate != null ? `${formatCurrency(r.eps_estimate, { decimals: 2 })} EPS` : ''}
                        {rev ? `${r.eps_estimate != null ? ' · ' : ''}${rev} rev` : ''}
                        {cap ? `${r.eps_estimate != null || rev ? ' · ' : ''}${cap}` : ''}
                      </span>
                    </div>
                  );
                }}
              />
            </div>
          ))}
        </div>
      )}
      <p className="text-micro text-ink-mute">
        {activeScope === 'mine'
          ? 'Listed dates only, for stocks you follow.'
          : 'Listed dates only, for companies worth $10 billion or more.'}{' '}
        Profit and revenue figures are the vendor&apos;s expectation, not a result. Bars: last four quarters against estimates, newest right (green beat, red missed), with the latest surprise %.
      </p>
    </section>
  );
}
