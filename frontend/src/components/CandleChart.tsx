'use client';

/**
 * The stock's price chart: one candle per bar, volume underneath, and the 20 and 50 bar averages. Hover or touch a bar
 * to read its open, high, low, close and volume. Daily and weekly bars come from the consolidated daily table, so the
 * last candle matches the price in the header. Green means the bar closed above where it opened, red below; nothing
 * else on the chart uses those colours.
 */

import { ChartStretch } from './ChartStretch';
import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatCompact, formatNumber } from '../lib/format';
import {
  RANGES,
  barAt,
  barLabel,
  barRange,
  barTick,
  cleanBars,
  isUp,
  movingAverage,
  priceAtY,
  rangeRequest,
  responseFrame,
  spanDays,
  splitWarmup,
  summarize,
  type CandleResponse,
  type RangeKey,
} from '../lib/candles';
import { KIND_WORD, placeEvents, type PlacedEvent, type StockEvent } from '../lib/events';
import { thesisKey, thesisPins, thesisRefresh, type ThesisState } from '../lib/thesis';
import { Button } from './ui/Button';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';
import { POLL } from './ui/DataProvider';

const NONE: (number | null)[] = [];
const VOL_H = 54;
const GAP = 8;
const PAD_R = 62;

const money = (v: number) => `$${formatNumber(v, { decimals: v >= 100 ? 2 : 3 })}`;

function path(values: (number | null)[], x: (i: number) => number, y: (v: number) => number): string {
  let d = '';
  let pen = false;
  values.forEach((v, i) => {
    if (v == null) {
      pen = false;
      return;
    }
    d += `${pen ? 'L' : 'M'}${x(i).toFixed(1)} ${y(v).toFixed(1)} `;
    pen = true;
  });
  return d.trim();
}

/** On a wide chart, the newest events get their words beside the mark; ones that would collide keep the mark alone. */
export function labelledEvents(placed: readonly PlacedEvent[], x: (i: number) => number, width: number): { e: PlacedEvent; text: string; left: boolean }[] {
  const out: { e: PlacedEvent; text: string; left: boolean; from: number; to: number }[] = [];
  for (const e of [...placed].reverse()) {
    if (e.kind === 'alert') continue;
    const first = (e.label || KIND_WORD[e.kind]).split(/[;:(]/)[0].trim();
    const text = first.length > 28 ? KIND_WORD[e.kind] : first;
    const w = text.length * 8 + 12;
    const left = x(e.i) + w > width;
    const from = left ? x(e.i) - w : x(e.i) - 6;
    const to = from + w + 6;
    if (out.some((o) => from < o.to && to > o.from)) continue;
    out.push({ e, text, left, from, to });
    if (out.length === 5) break;
  }
  return out;
}

/** `wide` is the company page: a filled line by default, taller, with the newest events named on the chart. */
export default function CandleChart({ ticker, wide = false }: { ticker: string; wide?: boolean }) {
  const [candles, setCandles] = React.useState(!wide);
  const [rangeKey, setRangeKey] = React.useState<RangeKey>('1Y');
  const [hover, setHover] = React.useState<number | null>(null);
  const [hoverY, setHoverY] = React.useState<number | null>(null);
  const [asTable, setAsTable] = React.useState(false);
  // A stretch dragged across, or one bar tapped. Both remember which chart they were made on, so a new ticker or range
  // starts clean without an effect to reset them.
  const [drag, setDrag] = React.useState<{ key: string; a: number; b: number; held: boolean } | null>(null);
  // Drawn at the width it is shown at, so candles fill the box rather than sitting in a letterboxed corner.
  // A state ref: the box only exists once the bars have loaded, so an effect keyed on it runs then.
  const [box, setBox] = React.useState<HTMLDivElement | null>(null);
  const [W, setW] = React.useState(800);
  React.useEffect(() => {
    if (!box || typeof ResizeObserver === 'undefined') return;
    const ro = new ResizeObserver(() => setW(Math.max(320, Math.round(box.clientWidth))));
    ro.observe(box);
    setW(Math.max(320, Math.round(box.clientWidth)));
    return () => ro.disconnect();
  }, [box]);
  const spec = RANGES.find((r) => r.key === rangeKey) ?? RANGES[3];
  // Extra earlier bars come back with the window so the averages are right from the first bar drawn.
  const { data, error } = useSWR<CandleResponse>(`/radar/candles/${encodeURIComponent(ticker)}?range=${rangeRequest(spec.key).ask}&warmup=200`, fetcher, {
    refreshInterval: spec.key === '1Y' || spec.key === '5Y' ? POLL.slow : POLL.standard,
    revalidateOnFocus: false,
  });
  const frame = responseFrame(data?.timeframe, spec.key);
  // Dated events from stored rows (earnings, filings, alerts), marked on the candles they fall on.
  const { data: eventData } = useSWR<StockEvent[]>(`/stocks/${encodeURIComponent(ticker)}/events?days=365`, fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false, shouldRetryOnError: false });

  const keep = rangeRequest(spec.key).keep;
  const drawn = React.useMemo(() => {
    const all = cleanBars(data?.candles);
    const split = splitWarmup(all, [movingAverage(all, 20), movingAverage(all, 50)]);
    if (keep == null || split.bars.length <= keep) return split;
    const cut = split.bars.length - keep;
    return { bars: split.bars.slice(cut), averages: split.averages.map((a) => a.slice(cut)) };
  }, [data, keep]);
  const bars = drawn.bars;
  const ma20 = drawn.averages[0] ?? NONE;
  const ma50 = drawn.averages[1] ?? NONE;
  const placed = React.useMemo(() => placeEvents(Array.isArray(eventData) ? eventData : [], bars, frame), [eventData, bars, frame]);
  const range = React.useMemo(() => barRange(bars, candles ? [ma20, ma50] : []), [bars, ma20, ma50, candles]);
  // Reading only: this never starts the model. It shares the bull and bear panel's cached copy.
  const { data: thesis } = useSWR<ThesisState>(thesisKey(ticker), fetcher, { refreshInterval: thesisRefresh, revalidateOnFocus: false, shouldRetryOnError: false });
  const pins = React.useMemo(() => (frame === '1d' ? thesisPins(thesis, bars) : []), [thesis, bars, frame]);
  const sum = React.useMemo(() => summarize(bars), [bars]);

  React.useEffect(() => setHover(null), [ticker, rangeKey]);

  const H = wide ? (W < 600 ? 320 : 440) : 300;
  const PLOT_H = H - VOL_H - GAP;
  const TOP = wide ? 34 : 0;
  const plotW = W - PAD_R;
  const slot = bars.length ? plotW / bars.length : plotW;
  const body = Math.max(1, Math.min(14, slot * 0.68));
  const x = (i: number) => slot * (i + 0.5);
  const y = (v: number) => (range ? PLOT_H - ((v - range.lo) / (range.hi - range.lo)) * (PLOT_H - TOP) : 0);
  const vy = (v: number) => (range && range.maxVolume > 0 ? H - (v / range.maxVolume) * VOL_H : H);

  const chartKey = `${ticker}|${rangeKey}`;
  const mark = drag && drag.key === chartKey ? drag : null;
  const shown = hover != null && bars[hover] ? bars[hover] : sum?.last ?? null;
  const prior = hover != null && hover > 0 ? bars[hover - 1] : null;
  const move = shown && prior ? (shown.close / prior.close - 1) * 100 : null;

  const barUnder = (e: React.PointerEvent<SVGSVGElement>): number | null => {
    const r = e.currentTarget.getBoundingClientRect();
    const f = ((e.clientX - r.left) / r.width) * (W / plotW);
    return f > 1 ? null : barAt(f, bars.length);
  };
  const onPointer = (e: React.PointerEvent<SVGSVGElement>) => {
    const r = e.currentTarget.getBoundingClientRect();
    const i = barUnder(e);
    setHover(i);
    setHoverY(((e.clientY - r.top) / r.height) * H);
    if (i != null && mark?.held && e.buttons > 0) setDrag({ key: chartKey, a: mark.a, b: i, held: true });
  };
  const onDown = (e: React.PointerEvent<SVGSVGElement>) => {
    const i = barUnder(e);
    onPointer(e);
    if (i != null) setDrag({ key: chartKey, a: i, b: i, held: true });
  };
  const onUp = () => {
    if (mark?.held) setDrag({ ...mark, held: false });
  };

  const closes = React.useMemo(() => bars.map((b) => b.close), [bars]);
  const named = wide ? labelledEvents(placed, x, plotW) : [];
  const ticks = range ? [0, 0.25, 0.5, 0.75, 1].map((t) => range.lo + (range.hi - range.lo) * t) : [];

  return (
    <section aria-label={`${ticker} price chart`} className="space-y-2 border-t border-line py-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div role="group" aria-label="How far back" className="flex flex-wrap gap-1.5">
          {RANGES.map((f) => (
            <Button key={f.key} variant="outline" size="sm" pressed={rangeKey === f.key} onClick={() => setRangeKey(f.key)}>
              {f.label}
            </Button>
          ))}
          <Button variant="outline" size="sm" pressed={candles} onClick={() => setCandles((v) => !v)} className="ml-2">
            Candles
          </Button>
        </div>
        <p className="text-micro text-ink-mute" aria-live="polite">
          {shown ? (
            <>
              <span className="text-ink-dim">{barLabel(shown.ts, frame)}</span>
              {'  '}
              Open {money(shown.open)} · High {money(shown.high)} · Low {money(shown.low)} · Close{' '}
              <span className={isUp(shown) ? 'text-positive' : 'text-negative'}>{money(shown.close)}</span>
              {move != null && (
                <span className={move >= 0 ? 'text-positive' : 'text-negative'}>
                  {' '}
                  ({move >= 0 ? '+' : '−'}
                  {formatNumber(Math.abs(move), { decimals: 2 })}%)
                </span>
              )}
              {shown.volume > 0 && <> · Volume {formatCompact(shown.volume)}</>}
            </>
          ) : (
            'Hover a bar to read it'
          )}
        </p>
      </div>

      {failedWithout(error, data) ? (
        <PanelError what="the price bars" inline />
      ) : !data ? (
        <LoadingLines lines={5} label={`Loading ${ticker} price bars`} />
      ) : !range || !sum ? (
        <p role="status" className="py-8 text-center text-xs text-ink-mute">
          No stored bars for {ticker} over {spec.label}. {spec.key === '1Y' || spec.key === '5Y' ? 'Daily history is kept for US stocks and ETFs.' : 'Intraday bars are kept only for the stocks being watched.'}
        </p>
      ) : (
        <>
          <div ref={setBox} className="w-full">
          <svg
            viewBox={`0 0 ${W} ${H}`}
            width={W}
            height={H}
            className="block touch-pan-y select-none"
            role="img"
            aria-label={`${ticker} ${candles ? 'candles' : 'closing prices'} over ${spec.label}, ${bars.length} bars, last close ${money(sum.last.close)}`}
            onPointerMove={onPointer}
            onPointerDown={onDown}
            onPointerUp={onUp}
            onPointerCancel={onUp}
            onPointerLeave={() => {
              setHover(null);
              setHoverY(null);
              onUp();
            }}
          >
            {mark && mark.a !== mark.b && <rect x={x(Math.min(mark.a, mark.b)) - slot / 2} y={0} width={Math.abs(x(mark.b) - x(mark.a)) + slot} height={H} fill="var(--accent)" opacity={0.14} />}
            {ticks.map((t) => (
              <g key={t}>
                <line x1={0} x2={plotW} y1={y(t)} y2={y(t)} className="stroke-line" strokeWidth={0.5} />
                <text x={plotW + 6} y={y(t) + 4} className="fill-ink-mute" fontSize={13}>
                  {formatNumber(t, { decimals: t >= 100 ? 0 : 2 })}
                </text>
              </g>
            ))}
            {!candles && (
              <>
                <path d={`${path(closes, x, y)} L${x(bars.length - 1).toFixed(1)} ${PLOT_H} L${x(0).toFixed(1)} ${PLOT_H} Z`} className="fill-sea" />
                <path d={path(closes, x, y)} fill="none" className="stroke-accent" strokeWidth={2.5} strokeLinejoin="round" />
                <line x1={0} x2={plotW} y1={PLOT_H} y2={PLOT_H} className="stroke-ink" strokeWidth={1.5} />
              </>
            )}
            {bars.map((b, i) => (
              <g key={b.ts} className={!candles ? 'text-ink-mute' : isUp(b) ? 'text-positive' : 'text-negative'}>
                <rect x={x(i) - body / 2} y={vy(b.volume)} width={body} height={Math.max(0, H - vy(b.volume))} fill="currentColor" opacity={candles ? 0.28 : 0.4} />
                {candles && (
                  <>
                    <line x1={x(i)} x2={x(i)} y1={y(b.high)} y2={y(b.low)} stroke="currentColor" strokeWidth={1} />
                    <rect x={x(i) - body / 2} y={Math.min(y(b.open), y(b.close))} width={body} height={Math.max(1, Math.abs(y(b.open) - y(b.close)))} fill={isUp(b) ? 'var(--bg-raised)' : 'currentColor'} stroke="currentColor" strokeWidth={1} />
                  </>
                )}
              </g>
            ))}
            {named.map(({ e, text, left }) => (
              <g key={`named-${e.i}-${e.kind}`} aria-hidden="true" pointerEvents="none">
                <line x1={x(e.i)} x2={x(e.i)} y1={26} y2={y(bars[e.i].close) - 6} className="stroke-caution" strokeWidth={1.5} />
                <circle cx={x(e.i)} cy={y(bars[e.i].close)} r={5.5} className="fill-page stroke-caution" strokeWidth={2.5} />
                <text x={x(e.i) + (left ? 1 : -1)} y={18} textAnchor={left ? 'end' : 'start'} fontSize={15} fontWeight={650} className="fill-ink">
                  {text}
                </text>
              </g>
            ))}
            {placed.map((e) => {
              const isNamed = named.some((n) => n.e === e);
              return (
              <g
                key={`${e.i}-${e.kind}`}
                transform={`translate(${x(e.i)} ${wide ? PLOT_H - 12 : 8})`}
                tabIndex={0}
                role="button"
                aria-label={`${KIND_WORD[e.kind]} on ${e.date}: ${e.label}`}
                className="cursor-pointer"
                onKeyDown={(k) => {
                  if (k.key !== 'Enter' && k.key !== ' ') return;
                  k.preventDefault();
                  setDrag({ key: chartKey, a: e.i, b: e.i, held: false });
                }}
              >
                {/* A wider invisible target: the shapes themselves are only a few pixels across. */}
                <circle r="9" fill="transparent" />
                <title>{`${KIND_WORD[e.kind]}, ${e.date}: ${e.label}`}</title>
                {!wide && <line y1="6" y2={PLOT_H - 8} stroke="var(--border-subtle)" strokeDasharray="1 3" />}
                {isNamed ? null : e.kind === 'earnings' ? (
                  <path d="M0 -5 l5 5 -5 5 -5 -5z" fill="var(--text-secondary)" />
                ) : e.kind === 'filing' ? (
                  <path d="M0 -5 l5 9 h-10z" fill="var(--text-secondary)" />
                ) : (
                  <circle r="3" fill="var(--text-secondary)" />
                )}
              </g>
              );
            })}
            {pins.map((p, n) => {
              // Pins on one bar stack upward from the foot of the price plot.
              const level = pins.slice(0, n).filter((q) => q.i === p.i).length;
              return (
                <g key={`${p.side}-${p.date}-${n}`} transform={`translate(${x(p.i)} ${PLOT_H - 8 - level * 14})`}>
                  <title>{`Point ${p.side === 'for' ? 'for' : 'against'}, from a fact dated ${p.date}: ${p.text}`}</title>
                  <circle r="6.5" className={p.side === 'for' ? 'fill-positive' : 'fill-negative'} />
                  <text textAnchor="middle" y="3.5" fontSize={11} fontWeight={700} className="fill-page">
                    {p.side === 'for' ? '+' : '−'}
                  </text>
                </g>
              );
            })}
            {candles && <path d={path(ma50, x, y)} fill="none" className="stroke-coast" strokeWidth={1.5} />}
            {candles && <path d={path(ma20, x, y)} fill="none" className="stroke-accent" strokeWidth={1.25} />}
            <line x1={0} x2={plotW} y1={y(sum.last.close)} y2={y(sum.last.close)} className="stroke-ink-mute" strokeWidth={0.75} strokeDasharray="2 3" />
            <rect x={plotW} y={y(sum.last.close) - 10} width={PAD_R} height={20} className={isUp(sum.last) ? 'fill-positive' : 'fill-negative'} />
            <text x={plotW + 4} y={y(sum.last.close) + 4.5} fontSize={13} className="fill-page" fontWeight={600}>
              {formatNumber(sum.last.close, { decimals: 2 })}
            </text>
            {hover != null && bars[hover] && (
              <line x1={x(hover)} x2={x(hover)} y1={0} y2={H} className="stroke-ink-dim" strokeWidth={0.75} />
            )}
            {hover != null && hoverY != null && range && priceAtY(hoverY - TOP, PLOT_H - TOP, range.lo, range.hi) != null && (
              <g>
                <line x1={0} x2={plotW} y1={hoverY} y2={hoverY} className="stroke-ink-dim" strokeWidth={0.75} />
                <rect x={plotW} y={hoverY - 10} width={PAD_R} height={20} className="fill-overlay" />
                <text x={plotW + 4} y={hoverY + 4.5} fontSize={13} className="fill-ink">
                  {formatNumber(priceAtY(hoverY - TOP, PLOT_H - TOP, range.lo, range.hi) ?? 0, { decimals: 2 })}
                </text>
              </g>
            )}
          </svg>
          <div className="flex justify-between text-micro text-ink-mute" style={{ width: plotW }} aria-hidden>
            {[0, 0.25, 0.5, 0.75, 1].map((f) => (
              <span key={f}>{barTick(bars[Math.min(bars.length - 1, Math.round(f * (bars.length - 1)))].ts, frame)}</span>
            ))}
          </div>
          </div>
          {mark && <ChartStretch ticker={ticker} rangeKey={spec.key} frame={frame} bars={bars} placed={placed} a={mark.a} b={mark.b} onClear={() => setDrag(null)} />}
          <p className="text-micro text-ink-mute">Drag across the chart to sum up a stretch. Tap a mark to read it.</p>
          <p className="flex flex-wrap items-center gap-x-4 gap-y-1 text-micro text-ink-mute">
            {candles && (
              <>
                <span>
                  <span className="mr-1 inline-block h-0.5 w-3 bg-accent align-middle" aria-hidden />
                  20-bar average
                </span>
                <span>
                  <span className="mr-1 inline-block h-0.5 w-3 bg-coast align-middle" aria-hidden />
                  50-bar average
                </span>
              </>
            )}
            {placed.length > 0 && <span>◆ earnings · ▲ filing · ● alert</span>}
            {pins.length > 0 && <span>⊕ ⊖ days named by the bull and bear points, not proof they moved the price</span>}
          </p>
          {data.history_limited && (
            <p className="text-micro text-caution">Stored history does not reach back this far, so the chart starts later. Intraday prices are stored only since mid-July.</p>
          )}
          <details className="text-micro text-ink-mute">
            <summary className="cursor-pointer select-none hover:text-ink">About this chart</summary>
            <p className="pt-1">{candles ? 'Hollow bar: closed higher. Filled bar: closed lower.' : 'The line is the closing price of each bar. The small bars under it are the volume.'}</p>
            <p>
              {bars.length} {frame === '1d' ? 'daily' : frame === '1w' ? 'weekly' : frame === '1h' ? 'hourly' : '5-minute'} bars, about {spanDays(bars)} days, {money(sum.low)} to {money(sum.high)}, {sum.changePct >= 0 ? 'up' : 'down'} {formatNumber(Math.abs(sum.changePct), { decimals: 1 })}% over the window
              {data.source ? ` · ${data.source.replace('timescale:daily_bars', 'consolidated daily prices')}` : ''}
            </p>
          </details>
          <p className="text-micro text-ink-mute">
            Latest bar: {barLabel(sum.last.ts, frame)}.{frame === '1d' || frame === '1w' ? '' : ' Free intraday prices can be up to 15 minutes late.'}{' '}
            <Button variant="link" size="sm" pressed={asTable} onClick={() => setAsTable((v) => !v)}>
              {asTable ? 'Hide the table' : 'Show as a table'}
            </Button>
          </p>
          {asTable && (
            <table className="w-full text-micro tabular-nums">
              <caption className="sr-only">Last 30 bars of {ticker}</caption>
              <thead className="text-ink-mute">
                <tr>
                  <th className="text-left font-normal">Bar</th>
                  <th className="text-right font-normal">Open</th>
                  <th className="text-right font-normal">High</th>
                  <th className="text-right font-normal">Low</th>
                  <th className="text-right font-normal">Close</th>
                  <th className="text-right font-normal">Volume</th>
                </tr>
              </thead>
              <tbody className="font-mono">
                {bars.slice(-30).reverse().map((b) => (
                  <tr key={b.ts} className="border-t border-line/60">
                    <td className="text-left font-sans text-ink-dim">{barTick(b.ts, frame)}</td>
                    <td className="text-right">{money(b.open)}</td>
                    <td className="text-right">{money(b.high)}</td>
                    <td className="text-right">{money(b.low)}</td>
                    <td className={`text-right ${isUp(b) ? 'text-positive' : 'text-negative'}`}>{money(b.close)}</td>
                    <td className="text-right">{formatCompact(b.volume)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </>
      )}
    </section>
  );
}
