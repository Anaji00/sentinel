'use client';

/** What is stored on one stock beyond price and news: earnings against estimates, options activity, courts, lobbying, contracts. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { ABSENT, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import { normalizeIvPct } from '../lib/liveSeries';
import { daysOld, recordGroups, type Dossier, type StockRecordsResponse } from '../lib/stockRecords';
import { Disclosure } from './ui/Disclosure';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const money = (v: number) => formatCurrency(v);
const figure = (v: number | null, decimals = 2) => (v == null ? ABSENT : formatNumber(v, { decimals }));
/** An option reading older than this many calendar days is called out: a long weekend is not. */
const STALE_DAYS = 5;

export function ReadingsView({ data, now }: { data: StockRecordsResponse; now: Date }) {
  const o = data.options;
  const age = o ? daysOld(o.day, now) : null;
  return (
    <>
      <div className="space-y-1">
        <h3 className="text-head font-bold leading-tight text-ink">Earnings against estimates</h3>
        {data.unavailable.includes('earnings') ? (
          <p className="text-xs tone-caution">Could not be read just now.</p>
        ) : data.earnings.length === 0 ? (
          <p className="text-xs text-ink-mute">No results on record.</p>
        ) : (
          <ul>
            {data.earnings.map((e) => (
              <li key={e.period} className="flex justify-between gap-3 border-t border-line/60 py-1 text-xs first:border-t-0">
                <span className="text-ink-dim">Quarter to {e.period}</span>
                <span className="font-mono text-ink">
                  {figure(e.eps_actual)} vs {figure(e.eps_estimate)}
                  {e.surprise_pct != null && (
                    <span className={e.surprise_pct >= 0 ? 'ml-2 text-positive' : 'ml-2 text-negative'}>
                      {formatPercent(e.surprise_pct, { decimals: 1, signed: true })}
                    </span>
                  )}
                </span>
              </li>
            ))}
          </ul>
        )}
      </div>
      <div className="space-y-1">
        <h3 className="text-head font-bold leading-tight text-ink">Options activity</h3>
        {data.unavailable.includes('options') ? (
          <p className="text-xs tone-caution">Could not be read just now.</p>
        ) : !o ? (
          <p className="text-xs text-ink-mute">No option reading on record.</p>
        ) : (
          <>
            <p className="text-xs text-ink">
              {figure(o.call_volume, 0)} calls and {figure(o.put_volume, 0)} puts traded ({figure(o.put_call_ratio)} puts per call). Swing priced
              into options near the current price, yearly rate: {(() => {
                const ivPct = normalizeIvPct(o.atm_iv);
                return ivPct == null ? ABSENT : formatPercent(ivPct, { decimals: 0 });
              })()}.
            </p>
            <p className={age != null && age > STALE_DAYS ? 'text-micro tone-caution' : 'text-micro text-ink-mute'}>
              As of {o.day}
              {age != null && age > STALE_DAYS ? `, ${age} days old. No newer reading is stored.` : '.'}
            </p>
          </>
        )}
      </div>
    </>
  );
}

function PublicRecords({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<Dossier>(`/civic/corporate-osint/${encodeURIComponent(ticker)}`, fetcher, { refreshInterval: POLL.rare });
  if (failedWithout(error, data)) return <PanelError inline what="the public records" onRetry={() => void mutate()} />;
  if (!data) return <LoadingLines />;
  const groups = recordGroups(data, money);
  if (groups.length === 0) {
    return <p className="text-xs text-ink-mute">No court, SEC, rule, lobbying or contract records matched to this company.</p>;
  }
  return (
    <div className="space-y-1">
      {groups.map((g) => (
        <Disclosure key={g.title} variant="row" label={`${g.title} (${g.lines.length})`}>
          <ul>
            {g.lines.map((l) => (
              <li key={l.key} className="flex justify-between gap-3 py-1 text-xs">
                {l.url ? (
                  <a href={l.url} target="_blank" rel="noreferrer" className="min-w-0 text-accent hover:underline">
                    {l.text}
                  </a>
                ) : (
                  <span className="min-w-0 text-ink-dim">{l.text}</span>
                )}
                <span className="shrink-0 font-mono text-ink-mute">{l.date}</span>
              </li>
            ))}
          </ul>
        </Disclosure>
      ))}
      <p className="text-micro text-ink-mute">Matched to the company by name. The newest few of each are shown.</p>
    </div>
  );
}

export function StockRecords({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<StockRecordsResponse>(`/stocks/${encodeURIComponent(ticker)}/records`, fetcher, {
    refreshInterval: POLL.rare,
  });
  return (
    <section aria-label="Records on this stock" className="space-y-3 border-t border-line py-4">
      <h2 className="title-3 text-ink">On record</h2>
      {failedWithout(error, data) ? (
        <PanelError inline what="earnings and options" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines />
      ) : (
        <ReadingsView data={data} now={new Date()} />
      )}
      <PublicRecords ticker={ticker} />
    </section>
  );
}

export default StockRecords;
