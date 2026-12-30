'use client';

/** Insiders' notices of proposed sales (Form 144; /filings/form144). */

import { saleTimeline } from '../lib/insiderTimeline';
import { StockLink } from './StockDrawer';
import { Disclosure } from './ui/Disclosure';
import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { POLL } from './ui/DataProvider';
import { LoadingLines } from './ui/Skeleton';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';

interface Notice {
  ticker: string | null;
  issuer_name: string | null;
  seller: string | null;
  relationship: string | null;
  shares: number | null;
  market_value: number | null;
  pct_outstanding: number | null;
  approx_sale_date: string | null;
  notice_date: string | null;
  accession: string;
}

/** "$1.2M" / "$89k". */
export function money(v: number | null): string {
  if (v == null) return '—';
  if (v >= 1e9) return `$${(v / 1e9).toFixed(1)}B`;
  if (v >= 1e6) return `$${(v / 1e6).toFixed(1)}M`;
  if (v >= 1e3) return `$${Math.round(v / 1e3)}k`;
  return `$${Math.round(v)}`;
}

/** One row per company, a dot for each notice on the day it was filed. Tap a company to open it. */
function SaleMap({ notices }: { notices: Notice[] }) {
  const [picked, setPicked] = React.useState<string | null>(null);
  const t = saleTimeline(notices);
  if (!t) return null;
  const chosen = t.rows.flatMap((r) => r.dots.map((d) => ({ ...d, ticker: r.ticker }))).find((d) => d.key === picked);
  const words = (d: { ticker: string; seller: string; value: number | null; day: string }) => `${d.ticker}: ${d.seller} filed on ${d.day} to sell about ${money(d.value)}.`;
  return (
    <div className="space-y-1.5">
      <ul className="space-y-1">
        {t.rows.map((r) => (
          <li key={r.ticker} className="grid grid-cols-[4rem_minmax(0,1fr)_7rem] items-center gap-2">
            <StockLink ticker={r.ticker} className="symbol text-ink hover:text-accent" />
            <svg viewBox="0 0 600 28" className="h-7 w-full" role="group" aria-label={`${r.name}: ${r.dots.length} notices`}>
              <line x1="14" x2="586" y1="14" y2="14" stroke="var(--border-subtle)" />
              {r.dots.map((d) => (
                <circle key={d.key} cx={14 + d.x * 572} cy={14} r={d.r} fill="var(--caution)" fillOpacity={picked === d.key ? 1 : 0.65} stroke={picked === d.key ? 'var(--text-primary)' : 'none'} tabIndex={0} role="button" aria-label={words({ ...d, ticker: r.ticker })} className="cursor-pointer" onClick={() => setPicked(d.key)} onPointerEnter={() => setPicked(d.key)} onFocus={() => setPicked(d.key)}>
                  <title>{words({ ...d, ticker: r.ticker })}</title>
                </circle>
              ))}
            </svg>
            <span className="text-right text-micro text-ink-mute">
              {r.sellers} seller{r.sellers === 1 ? '' : 's'} · {money(r.total || null)}
            </span>
          </li>
        ))}
      </ul>
      <div className="grid grid-cols-[4rem_minmax(0,1fr)_7rem] gap-2 font-mono text-micro text-ink-mute">
        <span />
        <span className="flex justify-between">
          <span>{t.from}</span>
          <span>{t.to}</span>
        </span>
        <span />
      </div>
      <p aria-live="polite" className="min-h-5 text-ink-dim">
        {chosen ? words(chosen) : 'Bigger dots are larger planned sales. A notice is a plan to sell, and many are routine.'}
      </p>
    </div>
  );
}

export function InsiderIntent() {
  const { data, error, mutate } = useSWR<{ notices: Notice[]; note?: string }>('/filings/form144?days=14&limit=60', fetcher, {
    refreshInterval: POLL.slow,
  });
  return (
    <section className="panel p-4 space-y-2 text-xs">
      <h2 className="title-3 text-ink">Insiders planning to sell (Form 144)</h2>
      <p className="text-ink-dim">
        Directors, officers and large holders must file a notice before selling restricted stock. It arrives ahead of
        the Form 4 that reports the sale. Largest first, last two weeks.
      </p>
      {failedWithout(error, data) ? (
        <PanelError inline what="Form 144 notices" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines />
      ) : data.notices.length === 0 ? (
        <p className="text-ink-mute">No notices collected yet; they arrive every ten minutes as filed.</p>
      ) : (
        <>
        <SaleMap notices={data.notices} />
        <Disclosure variant="row" label="Every notice, largest first" storageKey="filings:form144-list">
        <ul className="divide-y divide-line max-h-96 overflow-y-auto">
          {data.notices.map((n) => (
            <li key={n.accession} className="py-1.5 flex flex-wrap items-baseline gap-x-2">
              {n.ticker ? (
                <StockLink ticker={n.ticker} className="symbol text-ink hover:text-accent" />
              ) : (
                <span className="symbol text-ink">—</span>
              )}
              <span className="text-ink-dim">{n.seller ?? 'Unnamed'}</span>
              {n.relationship && <span className="text-ink-mute">({n.relationship})</span>}
              <span className="ml-auto font-mono text-ink">{money(n.market_value)}</span>
              <span className="text-micro text-ink-mute">
                {n.pct_outstanding != null ? `${n.pct_outstanding.toFixed(2)}% of shares · ` : ''}
                sale around {n.approx_sale_date ?? '?'}
              </span>
            </li>
          ))}
        </ul>
        </Disclosure>
        </>
      )}
      {data?.note && <p className="text-micro text-ink-mute">{data.note}</p>}
    </section>
  );
}

export default InsiderIntent;
