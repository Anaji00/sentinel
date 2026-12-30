'use client';

/**
 * One stock's last 90 days as a story: the closing price on top, then one lane per kind of data the collectors recorded about it,
 * each day shaded by how far it ran above that stock's usual level, with earnings dates. Point at a day to read
 * it; tap to list what was recorded. Marks show what happened on a day; they do not say what moved the price.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { plainHeadline, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import { webLink } from '../lib/stockRecords';
import {
  byDay,
  cellWords,
  closesOnDays,
  dayRange,
  heat,
  heatClass,
  kindWord,
  firstCounted,
  linePath,
  loudestFirst,
  notCountedYet,
  PER_STOCK_FROM,
  type DayRecords,
  type Story,
} from '../lib/story';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const WINDOWS = [30, 60, 90] as const;
const PRICE_H = 64;

function DayList({ ticker, day }: { ticker: string; day: string }) {
  const { data, error, mutate } = useSWR<DayRecords>(
    `/stocks/${encodeURIComponent(ticker)}/day?day=${day}`,
    fetcher,
    { revalidateOnFocus: false },
  );
  if (failedWithout(error, data))
    return <PanelError inline what={`the records for ${day}`} onRetry={() => void mutate()} />;
  if (!data) return <LoadingLines lines={2} />;
  if (data.records.length === 0)
    return (
      <p className="text-xs text-ink-mute">
        Nothing recorded with {ticker} as the main subject on {day}.
      </p>
    );
  return (
    <ul className="max-h-56 space-y-1 overflow-y-auto text-xs">
      {data.records.map((r, i) => {
        const href = webLink(r.url);
        const text = r.headline ? plainHeadline(r.headline) : kindWord(r.kind);
        return (
          <li key={`${r.at}-${i}`} className="flex gap-2">
            <span className="w-28 shrink-0 text-ink-mute">{kindWord(r.kind)}</span>
            {href ? (
              <a
                href={href}
                target="_blank"
                rel="noreferrer"
                className="min-w-0 text-accent hover:underline"
              >
                {text}
              </a>
            ) : (
              <span className="min-w-0 text-ink-dim">{text}</span>
            )}
          </li>
        );
      })}
    </ul>
  );
}

function formatEpsLine(e: { day: string; eps_actual: number | null; eps_estimate: number | null }): string {
  const fmt = (n: number) => formatCurrency(n, { decimals: 2, compact: false });
  if (e.eps_actual != null && e.eps_estimate != null) {
    const diff = e.eps_actual - e.eps_estimate;
    const verdict = diff > 0 ? 'beat' : diff < 0 ? 'missed' : 'matched';
    const pct =
      Math.abs(e.eps_estimate) > 1e-6
        ? ` (${formatPercent(diff / Math.abs(e.eps_estimate), { from: 'ratio', decimals: 1, signed: true })})`
        : '';
    return `EPS ${fmt(e.eps_actual)} vs ${fmt(e.eps_estimate)} est. · ${verdict}${pct}`;
  }
  if (e.eps_actual != null) return `EPS ${fmt(e.eps_actual)} reported`;
  if (e.eps_estimate != null) return `EPS ${fmt(e.eps_estimate)} est., no result stored`;
  return 'no result stored';
}

export function StoryView({ data, today, span }: { data: Story; today: Date; span: number }) {
  const days = React.useMemo(() => dayRange(span, today), [span, today]);
  const [hover, setHover] = React.useState<number | null>(null);
  const [picked, setPicked] = React.useState<string | null>(null);
  const lanes = React.useMemo(
    () => loudestFirst(data.lanes).map((l) => ({ kind: l.kind, cells: byDay(l) })),
    [data.lanes],
  );
  const closes = closesOnDays(days, data.closes);
  const path = linePath(closes, days.length * 10, PRICE_H, 2, true);
  const first = firstCounted(data.lanes);
  const earnings = new Map(data.earnings.map((e) => [e.day.slice(0, 10), e]));
  const inWindowEarnings = data.earnings.filter((e) => {
    const d = e.day.slice(0, 10);
    return d >= days[0] && d <= days[days.length - 1];
  });
  const at = hover ?? (picked ? days.indexOf(picked) : null);
  const focusDay = at != null && at >= 0 ? days[at] : null;
  const focusEarn = focusDay ? earnings.get(focusDay) : undefined;
  const columnAt = (e: React.MouseEvent<HTMLDivElement>) => {
    const r = e.currentTarget.getBoundingClientRect();
    const i = Math.floor(((e.clientX - r.left) / r.width) * days.length);
    return i >= 0 && i < days.length ? i : null;
  };
  const firstClose = closes.find((c) => c != null);
  const lastClose = [...closes].reverse().find((c) => c != null);
  const move = firstClose != null && lastClose != null ? (lastClose / firstClose - 1) * 100 : null;

  return (
    <div className="space-y-2">
      <p className="text-xs text-ink-dim" aria-live="polite">
        {focusDay ? (
          <>
            <span className="font-mono text-ink">{focusDay}</span>
            {closes[at!] != null && (
              <> · close {formatCurrency(closes[at!]!, { decimals: 2, compact: false })}</>
            )}
            {focusEarn && <> · {formatEpsLine(focusEarn)}</>}
          </>
        ) : (
          <>
            {move != null && (
              <span className={move >= 0 ? 'text-positive' : 'text-negative'}>
                {move >= 0 ? '+' : ''}
                {formatNumber(move, { decimals: 1 })}% over the window.{' '}
              </span>
            )}
            Point at a day to read it, tap to see what was recorded.
          </>
        )}
      </p>
      <div className="grid grid-cols-[8rem_minmax(0,1fr)] gap-x-2">
        <div className="flex flex-col justify-between py-1 text-micro text-ink-mute">
          <span>Close</span>
          <span>Earnings</span>
        </div>
        <div
          className="relative cursor-crosshair select-none"
          onPointerMove={(e) => setHover(columnAt(e))}
          onPointerLeave={() => setHover(null)}
          onClick={(e) => {
            const i = columnAt(e);
            if (i != null) setPicked(days[i] === picked ? null : days[i]);
          }}
          role="img"
          aria-label={`${data.ticker}: closing price and ${lanes.length} kinds of recorded activity over ${span} days`}
        >
          {at != null && at >= 0 && (
            <div
              className="pointer-events-none absolute inset-y-0 z-10 w-px bg-accent/70"
              style={{ left: `${((at + 0.5) / days.length) * 100}%` }}
            />
          )}
          {path ? (
            <svg
              viewBox={`0 0 ${days.length * 10} ${PRICE_H}`}
              preserveAspectRatio="none"
              className="h-16 w-full"
            >
              <path
                d={path}
                fill="none"
                stroke="currentColor"
                strokeWidth={1.5}
                vectorEffect="non-scaling-stroke"
                className="text-accent"
              />
            </svg>
          ) : (
            <p className="py-4 text-xs text-ink-mute">No stored closes in this window.</p>
          )}
          <div className="mt-1 flex h-3 items-center">
            {days.map((d) => {
              const e = earnings.get(d);
              if (!e) return <span key={d} className="flex-1" />;
              const reported = e.eps_actual != null;
              const beat =
                reported && e.eps_estimate != null ? e.eps_actual! >= e.eps_estimate : null;
              return (
                <span
                  key={d}
                  className="flex flex-1 justify-center"
                  title={`${d}: ${formatEpsLine(e)}`}
                >
                  <span
                    className={`h-2.5 w-2.5 rounded-full border-2 ${
                      !reported
                        ? 'border-ink-mute'
                        : beat === null
                          ? 'border-ink bg-ink'
                          : beat
                            ? 'border-positive bg-positive'
                            : 'border-negative bg-negative'
                    }`}
                  />
                </span>
              );
            })}
          </div>
          {inWindowEarnings.length > 0 && (
            <div className="mt-1.5 flex flex-wrap gap-1.5 text-micro">
              {inWindowEarnings.map((e) => {
                const beat =
                  e.eps_actual != null && e.eps_estimate != null ? e.eps_actual >= e.eps_estimate : null;
                const tone =
                  beat === null
                    ? 'border-line text-ink-dim'
                    : beat
                      ? 'border-positive/40 text-positive'
                      : 'border-negative/40 text-negative';
                return (
                  <span key={e.day} className={`rounded border bg-inset px-1.5 py-0.5 font-mono tabular-nums ${tone}`}>
                    {e.day.slice(0, 10)}: {formatEpsLine(e)}
                  </span>
                );
              })}
            </div>
          )}
        </div>
        <div className="col-span-2 mt-1 space-y-px">
          {lanes.map((l) => (
            <div key={l.kind} className="grid grid-cols-[8rem_minmax(0,1fr)] items-center gap-x-2">
              <span
                className="truncate text-micro text-ink-mute"
                title={
                  PER_STOCK_FROM[l.kind]
                    ? `Counted per stock from ${PER_STOCK_FROM[l.kind]}`
                    : undefined
                }
              >
                {kindWord(l.kind)}
                {PER_STOCK_FROM[l.kind] && <span className="text-ink-mute/70">*</span>}
              </span>
              <div
                className="relative flex h-3.5 cursor-crosshair select-none gap-px"
                onPointerMove={(e) => setHover(columnAt(e))}
                onPointerLeave={() => setHover(null)}
                onClick={(e) => {
                  const i = columnAt(e);
                  if (i != null) setPicked(days[i] === picked ? null : days[i]);
                }}
              >
                {at != null && at >= 0 && (
                  <div
                    className="pointer-events-none absolute inset-y-0 z-10 w-px bg-accent/70"
                    style={{ left: `${((at + 0.5) / days.length) * 100}%` }}
                  />
                )}
                {days.map((d) => {
                  const c = l.cells.get(d);
                  if (!c && first && d < first) {
                    return (
                      <span
                        key={d}
                        className="flex-1 border border-dashed border-line/40"
                        title={`No daily counts stored before ${first}`}
                      />
                    );
                  }
                  if (!c && notCountedYet(l.kind, d)) {
                    return (
                      <span
                        key={d}
                        className="flex-1 bg-[repeating-linear-gradient(45deg,transparent_0_2px,var(--color-line)_2px_3px)]"
                        title={`${kindWord(l.kind)}: not counted per stock before ${PER_STOCK_FROM[l.kind]}`}
                      />
                    );
                  }
                  return (
                    <span
                      key={d}
                      className={`flex-1 rounded-[1px] ${c ? heatClass(heat(c)) : ''}`}
                      title={cellWords(l.kind, c)}
                    />
                  );
                })}
              </div>
            </div>
          ))}
        </div>
      </div>
      {focusDay && lanes.some((l) => l.cells.has(focusDay)) && (
        <ul className="flex flex-wrap gap-x-4 gap-y-0.5 text-micro text-ink-dim">
          {lanes
            .filter((l) => l.cells.has(focusDay))
            .map((l) => (
              <li key={l.kind}>{cellWords(l.kind, l.cells.get(focusDay))}</li>
            ))}
        </ul>
      )}
      {picked && (
        <div className="space-y-1 border-t border-line py-2">
          <div className="flex items-center justify-between">
            <span className="text-xs font-semibold text-ink">Recorded on {picked}</span>
            <Button size="sm" variant="link" onClick={() => setPicked(null)}>
              Close
            </Button>
          </div>
          <DayList ticker={data.ticker} day={picked} />
        </div>
      )}
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-micro text-ink-mute">
        <span className="flex items-center gap-1">
          <span className="h-2 w-3 rounded-[1px] bg-caution/15" /> usual
        </span>
        <span className="flex items-center gap-1">
          <span className="h-2 w-3 rounded-[1px] bg-caution/70" /> well above usual
        </span>
        <span className="flex items-center gap-1">
          <span className="h-2 w-3 rounded-[1px] bg-negative" /> far above
        </span>
        <span>Blank: nothing recorded that day.</span>
        {first && first > days[0] && <span>Dashed: no daily counts stored before {first}.</span>}
        {lanes.some((l) => PER_STOCK_FROM[l.kind]) && (
          <span>
            * Striped: counted per stock only from 15 Dec, so earlier days are unknown, not quiet.
          </span>
        )}
      </div>
      {data.unavailable.length > 0 && (
        <p className="text-micro tone-caution">Could not read: {data.unavailable.join(', ')}.</p>
      )}
    </div>
  );
}

export function StockStory({ ticker }: { ticker: string }) {
  const [span, setSpan] = React.useState<(typeof WINDOWS)[number]>(60);
  const { data, error, mutate } = useSWR<Story>(
    `/stocks/${encodeURIComponent(ticker)}/story?days=90`,
    fetcher,
    { refreshInterval: POLL.rare },
  );
  const [today] = React.useState(() => new Date());
  return (
    <section
      aria-label="What happened around each move"
      className="space-y-2 border-t border-line py-4"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="title-3 text-ink">What happened around each move</h2>
        <div className="flex gap-1" role="group" aria-label="Window">
          {WINDOWS.map((w) => (
            <Button
              key={w}
              size="sm"
              pressed={span === w}
              variant={span === w ? 'secondary' : 'outline'}
              onClick={() => setSpan(w)}
            >
              {w} days
            </Button>
          ))}
        </div>
      </div>
      {failedWithout(error, data) ? (
        <PanelError inline what="the stock's story" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={4} />
      ) : data.lanes.length === 0 && data.closes.length === 0 ? (
        <p className="text-xs text-ink-mute">Nothing stored about {ticker} in the last 90 days.</p>
      ) : (
        <StoryView data={data} today={today} span={span} />
      )}
      <p className="text-micro text-ink-mute">
        Shading compares each day with this stock&apos;s own usual level for that kind of data. It
        shows what was recorded, not what moved the price.
      </p>
    </section>
  );
}

export default StockStory;
