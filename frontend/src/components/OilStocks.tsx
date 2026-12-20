'use client';

/** The EIA's weekly petroleum stocks and how unusual this week is (/radar/eia-stocks). */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { POLL } from './ui/DataProvider';
import { LoadingLines } from './ui/Skeleton';

interface Row {
  series: string;
  label: string;
  week_ending: string;
  level: number;
  change: number;
  change_z: number | null;
  vs_five_year_pct: number | null;
}

/** A week's change in words, millions of barrels. */
export function changeWords(r: Pick<Row, 'change' | 'change_z'>): string {
  const mb = (Math.abs(r.change) / 1000).toFixed(1);
  const dir = r.change < 0 ? 'drew' : 'built';
  const z = r.change_z == null ? null : Math.abs(r.change_z);
  const size = z == null ? '' : z >= 2 ? ', unusually large' : z >= 1 ? ', larger than usual' : ', a normal week';
  return `${dir} ${mb}M barrels${size}`;
}

export function OilStocks() {
  const { data } = useSWR<{ series: Row[]; source: string }>('/radar/eia-stocks', fetcher, { refreshInterval: POLL.slow });
  return (
    <section className="panel p-4 space-y-2 text-xs">
      <h2 className="text-sm font-semibold text-ink">Oil and fuel stockpiles (weekly)</h2>
      <p className="text-ink-dim">
        US inventories from the EIA each Wednesday. A big draw (falling stocks) tends to lift prices. Each change is
        compared with three years of weekly changes, and each level with the five-year average for the same week.
      </p>
      {!data || data.series.length === 0 ? (
        <LoadingLines />
      ) : (
        <ul className="grid grid-cols-1 sm:grid-cols-2 gap-2">
          {data.series.map((r) => {
            const z = r.change_z == null ? 0 : Math.abs(r.change_z);
            const isUnusual = z >= 1.5;
            const tone = !isUnusual ? 'text-ink-dim' : r.change < 0 ? 'text-positive' : 'text-caution';
            const devPct = r.vs_five_year_pct;
            const barWidth = devPct == null ? 0 : Math.min(50, Math.abs(devPct) * 2.5);
            return (
              <li key={r.series} className="rounded-md border border-line bg-inset p-3 space-y-1.5">
                <div className="flex items-baseline justify-between gap-2">
                  <span className="text-ink font-medium">{r.label}</span>
                  <span className="font-mono text-micro tabular-nums text-ink-mute">
                    {(r.level / 1000).toFixed(1)}M bbl
                  </span>
                </div>
                <div className={`font-medium ${tone}`}>{changeWords(r)}</div>
                {devPct != null && (
                  <div className="space-y-0.5">
                    <div className="relative h-1.5 w-full rounded-full bg-raised overflow-hidden" aria-hidden>
                      <div className="absolute inset-y-0 left-1/2 w-px bg-line-strong" />
                      <div
                        className={`absolute inset-y-0 rounded-full ${devPct < 0 ? 'bg-positive/75' : 'bg-caution/75'}`}
                        style={{
                          left: devPct < 0 ? `${50 - barWidth}%` : '50%',
                          width: `${barWidth}%`,
                        }}
                      />
                    </div>
                    <div className="flex justify-between font-mono text-micro tabular-nums text-ink-mute">
                      <span>{devPct > 0 ? '+' : ''}{devPct.toFixed(1)}% vs 5y avg</span>
                      <span>wk {r.week_ending}</span>
                    </div>
                  </div>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}

export default OilStocks;
