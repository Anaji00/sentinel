'use client';

/**
 * One measure over time, with a hairline that reads the nearest date. Each chart has its own single scale; charts that
 * share `from` line up when stacked, which is how traffic, gasoline and oil are compared here.
 */

import React from 'react';
import { PALETTE } from '../../lib/palette';
import { useWidth } from '../../lib/useWidth';

export interface ChartLine {
  name: string;
  points: { day: string; value: number }[];
  /** The main line takes the accent, a second one the text colour. */
  main?: boolean;
}

const H = 200;
const PAD = { left: 52, right: 12, top: 24, bottom: 24 };

const ms = (day: string) => Date.parse(`${day}T00:00:00Z`);
const isoDay = (t: number) => new Date(t).toISOString().slice(0, 10);
const dayWords = (t: number) => new Date(t).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' });

export function TimeChart({
  title,
  unit,
  lines,
  from,
  events = [],
  level,
  format,
  activeDay,
  onActiveDay,
}: {
  title: string;
  unit: string;
  lines: ChartLine[];
  from: string;
  events?: { day: string; label: string }[];
  /** A dashed line for normal. */
  level?: { value: number; label: string } | null;
  format: (n: number) => string;
  /** Optional shared YYYY-MM-DD crosshair synchronized across stacked charts. */
  activeDay?: string | null;
  onActiveDay?: (day: string | null) => void;
}) {
  const [localAt, setLocalAt] = React.useState<number | null>(null);
  const [measure, W] = useWidth<SVGSVGElement>(640);
  const drawn = lines
    .map((l) => ({
      ...l,
      points: l.points.filter((p) => Number.isFinite(p.value) && Number.isFinite(ms(p.day)) && p.day >= from),
    }))
    .filter((l) => l.points.length > 0);
  const all = drawn.flatMap((l) => l.points);
  if (all.length < 2) return <p className="text-sm text-ink-dim">{title}: not read.</p>;

  const t0 = ms(from);
  const t1 = Math.max(...all.map((p) => ms(p.day)));
  const levelVal = level && Number.isFinite(level.value) ? level.value : 0;
  const top = Math.max(...all.map((p) => p.value), levelVal) * 1.08 || 1;
  const x = (t: number) => PAD.left + ((t - t0) / Math.max(1, t1 - t0)) * (W - PAD.left - PAD.right);
  const y = (v: number) => H - PAD.bottom - (v / top) * (H - PAD.top - PAD.bottom);
  const days = [...new Set(all.map((p) => ms(p.day)))].sort((a, b) => a - b);

  let syncedAt: number | null = null;
  if (activeDay) {
    const target = ms(activeDay);
    if (Number.isFinite(target) && target >= t0 && target <= t1 + 7 * 86_400_000 && days.length > 0) {
      syncedAt = days.reduce((best, d) => (Math.abs(d - target) < Math.abs(best - target) ? d : best), days[0]);
    }
  }

  const at = activeDay !== undefined ? syncedAt : localAt;

  const setPicked = (next: number | null) => {
    setLocalAt(next);
    onActiveDay?.(next === null ? null : isoDay(next));
  };

  const read = (clientX: number, el: SVGSVGElement) => {
    const box = el.getBoundingClientRect();
    const plotW = W - PAD.left - PAD.right;
    if (!(box.width > 0) || !(plotW > 0)) return;
    const t = t0 + ((((clientX - box.left) / box.width) * W - PAD.left) / plotW) * (t1 - t0);
    if (!Number.isFinite(t)) return;
    setPicked(days.reduce((best, d) => (Math.abs(d - t) < Math.abs(best - t) ? d : best), days[0]));
  };
  const step = (by: number) => {
    const cur = at === null ? days.length - 1 : days.indexOf(at);
    const next = days[Math.min(days.length - 1, Math.max(0, (cur < 0 ? days.length - 1 : cur) + by))];
    setPicked(next);
  };
  const shownAt = at ?? days[days.length - 1];
  // Sources report on different weekdays, so each line gives its own nearest reading within a week.
  const values = drawn.map((l) => {
    const near = l.points.reduce((a, b) => (Math.abs(ms(b.day) - shownAt) < Math.abs(ms(a.day) - shownAt) ? b : a));
    return { name: l.name, main: l.main, value: Math.abs(ms(near.day) - shownAt) <= 7 * 86_400_000 ? near.value : null };
  });
  const colour = (l: { main?: boolean }) => (l.main ? PALETTE.accent : PALETTE.textPrimary);

  return (
    <figure className="space-y-2">
      <figcaption className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1 text-sm">
        <span className="font-semibold text-ink">
          {title} <span className="font-normal text-ink-dim">({unit})</span>
        </span>
        <span className="flex flex-wrap gap-x-4 text-ink-dim">
          <span>{dayWords(shownAt)}</span>
          {values.map((v) => (
            <span key={v.name} className="inline-flex items-center gap-1.5">
              <svg width={12} height={3} aria-hidden>
                <line x1={0} x2={12} y1={1.5} y2={1.5} stroke={colour(v)} strokeWidth={2} />
              </svg>
              <span className="font-semibold tabular-nums text-ink">{v.value === null ? 'no count' : format(v.value)}</span> {v.name}
            </span>
          ))}
        </span>
      </figcaption>
      <svg
        ref={measure}
        height={H}
        viewBox={`0 0 ${W} ${H}`}
        className="w-full touch-pan-y"
        role="img"
        tabIndex={0}
        aria-label={`${title}, ${unit}. Latest: ${values.map((v) => `${v.name} ${v.value === null ? 'no count' : format(v.value)}`).join(', ')}. Arrow keys read other dates.`}
        onPointerMove={(e) => read(e.clientX, e.currentTarget)}
        onPointerLeave={() => setPicked(null)}
        onKeyDown={(e) => {
          if (e.key === 'ArrowLeft') step(-1);
          else if (e.key === 'ArrowRight') step(1);
          else return;
          e.preventDefault();
        }}
      >
        {[0, top / 2 / 1.08, top / 1.08].map((v) => (
          <g key={v}>
            <line x1={PAD.left} x2={W - PAD.right} y1={y(v)} y2={y(v)} stroke={PALETTE.borderSubtle} />
            <text x={PAD.left - 6} y={y(v) + 3} textAnchor="end" fontSize={13} fill={PALETTE.textMuted}>
              {format(v)}
            </text>
          </g>
        ))}
        {level && (
          <g>
            <line x1={PAD.left} x2={W - PAD.right} y1={y(level.value)} y2={y(level.value)} stroke={PALETTE.textMuted} strokeDasharray="5 4" />
            <text x={W - PAD.right} y={y(level.value) - 4} textAnchor="end" fontSize={13} fill={PALETTE.textSecondary} stroke={PALETTE.bgBase} strokeWidth={4} paintOrder="stroke">
              {level.label}
            </text>
          </g>
        )}
        {events
          .filter((e) => ms(e.day) >= t0 && ms(e.day) <= t1)
          .map((e) => (
            <g key={e.day}>
              <line x1={x(ms(e.day))} x2={x(ms(e.day))} y1={PAD.top - 14} y2={H - PAD.bottom} stroke={PALETTE.caution} strokeWidth={1.5} />
              <text x={x(ms(e.day)) + 4} y={PAD.top - 6} fontSize={13} fill={PALETTE.textSecondary}>
                {e.label}
              </text>
            </g>
          ))}
        {drawn.map((l) =>
          l.points.length === 1 ? (
            <circle
              key={l.name}
              cx={x(ms(l.points[0].day))}
              cy={y(l.points[0].value)}
              r={3.5}
              fill={colour(l)}
            />
          ) : (
            <polyline
              key={l.name}
              points={l.points.map((p) => `${x(ms(p.day)).toFixed(1)},${y(p.value).toFixed(1)}`).join(' ')}
              fill="none"
              stroke={colour(l)}
              strokeWidth={2.5}
              strokeLinejoin="round"
            />
          ),
        )}
        {at !== null && <line x1={x(at)} x2={x(at)} y1={PAD.top} y2={H - PAD.bottom} stroke={PALETTE.borderStrong} />}
        <text x={PAD.left} y={H - 6} fontSize={13} fill={PALETTE.textMuted}>
          {dayWords(t0)}
        </text>
        <text x={W - PAD.right} y={H - 6} textAnchor="end" fontSize={13} fill={PALETTE.textMuted}>
          {dayWords(t1)}
        </text>
      </svg>
    </figure>
  );
}
