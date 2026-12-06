'use client';

/**
 * Shipping and retail: the free alternative-data feeds, from /alt-data. IMF PortWatch ship traffic (estimates, released weekly), US Census retail
 * sales by kind of store (a survey, not card data) and the New York Fed's supply-chain pressure index. Each feed says whether it is current.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { feedTone, signed, type AltData, type Traffic } from '../lib/altData';
import AltDataKeyed from './AltDataKeyed';
import { SeriesList } from './AltDataSeries';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber } from '../lib/format';
import { POLL } from './ui/DataProvider';
import { EmptyState } from './ui/EmptyState';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';
import { Sparkline } from './ui/Sparkline';
import { StockLink } from './StockDrawer';

function Panel({ title, note, children }: { title: string; note: string; children: React.ReactNode }) {
  return (
    <section aria-label={title} className="space-y-2 rounded-md border border-line bg-raised p-4">
      <h2 className="text-head font-semibold text-ink">{title}</h2>
      {children}
      <p className="text-micro text-ink-mute">{note}</p>
    </section>
  );
}

function TrafficList({ items, unit }: { items: Traffic[]; unit: string }) {
  if (items.length === 0) return <EmptyState kind="empty" title="Nothing stored yet" detail="The first load follows the collector's start." />;
  return (
    <ul className="max-h-96 divide-y divide-line overflow-y-auto">
      {items.map((t) => (
        <li key={t.id} className="flex items-center gap-3 py-1.5">
          <div className="min-w-0 flex-1">
            <div className="truncate text-sm text-ink">{t.name}</div>
            <div className="text-micro text-ink-mute">28 days to {t.as_of}</div>
          </div>
          <Sparkline values={t.weekly} width={72} height={24} label={`${t.name}, last six months`} />
          <div className="w-24 text-right font-mono text-xs text-ink">
            {formatNumber(t.per_day, { decimals: t.per_day >= 100 ? 0 : 1 })} {unit}
          </div>
          <div className="w-20 text-right font-mono text-xs text-ink-dim" title="Against the same 28 days a year earlier">
            {t.yoy_pct == null ? 'n/a' : `${signed(t.yoy_pct)}%`}
          </div>
        </li>
      ))}
    </ul>
  );
}

export default function AltDataBoard() {
  const { data, error, mutate } = useSWR<AltData>('/alt-data', fetcher, { refreshInterval: POLL.rare });

  if (failedWithout(error, data)) return <PanelError what="shipping and retail data" onRetry={() => void mutate()} />;
  if (!data) return <LoadingLines lines={8} label="Loading shipping and retail data" />;

  return (
    <div className="space-y-5">
      <p role="note" className="text-sm text-ink-dim">
        {data.notes.use} {data.notes.satellite}
      </p>
      <ul aria-label="Feed status" className="grid gap-3 sm:grid-cols-3">
        {data.health.map((h) => (
          <li key={h.feed} className="rounded-md border border-line bg-raised p-3">
            <div className="flex items-baseline justify-between gap-2">
              <span className="text-sm text-ink">{h.label}</span>
              <span className={`text-micro font-semibold ${feedTone(h.status)}`}>{h.status}</span>
            </div>
            <div className="text-micro text-ink-mute">
              {h.cadence}. {h.detail}
            </div>
          </li>
        ))}
      </ul>
      <div className="grid gap-5 xl:grid-cols-2">
        <Panel title="Chokepoint transits" note={data.notes.portwatch}>
          <TrafficList items={data.chokepoints} unit="/day" />
        </Panel>
        <Panel title="US ports: containers imported" note={data.notes.portwatch}>
          <TrafficList items={data.ports.filter((p) => p.per_day > 0)} unit="t/day" />
        </Panel>
        <Panel title="Retail sales by kind of store" note={data.notes.census_retail}>
          {data.retail ? (
            <>
              <p className="text-sm text-ink-dim">
                All retail and food services {signed(data.retail.total_yoy_pct)}% on a year earlier, released {data.retail.published_at}.
              </p>
              <ul className="divide-y divide-line">
                {data.retail.lines.map((l) => (
                  <li key={l.naics} className="flex items-center gap-3 py-1.5">
                    <div className="min-w-0 flex-1 truncate text-sm text-ink">{l.label}</div>
                    <div className="text-micro text-ink-mute">
                      {l.month.slice(0, 7)} {l.estimate}
                    </div>
                    <div className="w-20 text-right font-mono text-xs text-ink">{signed(l.yoy_pct)}%</div>
                    <div className="w-24 text-right font-mono text-xs text-ink-dim" title="Points above or below all retail">
                      {signed(l.versus_total_pts)} pts
                    </div>
                  </li>
                ))}
              </ul>
            </>
          ) : (
            <EmptyState kind="empty" title="No release stored yet" detail="The collector reads the Census files twice a day." />
          )}
        </Panel>
        <Panel title="Supply-chain pressure" note={data.notes.gscpi}>
          {data.pressure ? (
            <div className="flex items-center gap-4">
              <Sparkline values={data.pressure.values} width={240} height={64} label="Supply-chain pressure, last five years" />
              <div>
                <div className="font-mono text-lg text-ink">{signed(data.pressure.values[data.pressure.values.length - 1], 2)}</div>
                <div className="text-micro text-ink-mute">
                  for {data.pressure.months[data.pressure.months.length - 1].slice(0, 7)}, published {data.pressure.vintage.slice(0, 7)}
                </div>
              </div>
            </div>
          ) : (
            <EmptyState kind="empty" title="No index stored yet" detail="The collector reads the New York Fed file twice a day." />
          )}
        </Panel>
        <Panel title="Jobs, borders and drought" note={data.notes.series}>
          <SeriesList lines={data.series} />
        </Panel>
        <Panel title="World commodity prices" note={data.notes.world}>
          <SeriesList lines={data.world ?? []} />
        </Panel>
        <Panel title="Policy rates and inflation abroad" note={data.notes.rates}>
          <SeriesList lines={data.rates ?? []} />
        </Panel>
        <Panel title="Software package downloads" note={data.notes.downloads}>
          <SeriesList lines={data.downloads} />
        </Panel>
        <Panel title="Macro figures: publisher against earlier FRED copies" note={data.notes.publishers}>
          {data.publisher_check.length ? (
            <ul className="divide-y divide-line">
              {data.publisher_check.map((c) => (
                <li key={c.series} className="flex items-center gap-3 py-1.5 text-sm text-ink">
                  <span className="flex-1 font-mono text-xs">{c.series}</span>
                  <span className="text-ink-dim">
                    {c.agreeing} of {c.compared} periods agree
                  </span>
                </li>
              ))}
            </ul>
          ) : (
            <EmptyState kind="empty" title="Nothing to compare yet" detail="The first read follows the collector's start." />
          )}
        </Panel>
        <Panel title="Company attention on Wikipedia" note={data.notes.wikipedia}>
          {data.attention ? (
            <>
              <p className="text-sm text-ink-dim">
                Most unusual of {data.attention.companies} companies, week to {data.attention.day}.
              </p>
              <ul className="divide-y divide-line">
                {data.attention.top.map((a) => (
                  <li key={a.ticker} className="flex items-center gap-3 py-1.5">
                    <StockLink ticker={a.ticker} className="w-16 font-mono text-xs text-ink hover:text-ink-dim">
                      {a.ticker}
                    </StockLink>
                    <div className="min-w-0 flex-1 truncate text-sm text-ink-dim">{a.article}</div>
                    <div className="w-28 text-right font-mono text-xs text-ink">{formatNumber(a.times_usual, { decimals: 1 })}x usual</div>
                  </li>
                ))}
              </ul>
            </>
          ) : (
            <EmptyState kind="empty" title="No attention figures yet" detail="The first read of the page-view history takes about an hour and a half." />
          )}
        </Panel>
      </div>
      <AltDataKeyed />
    </div>
  );
}
