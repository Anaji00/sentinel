'use client';

/**
 * Today's centrepiece: the practice portfolio against the S&P 500 as one large chart you can play, drag across or tap. The
 * sentence above it describes whatever day is picked. Days with filled orders carry a dot (a larger one for a rebalance).
 */

import React, { useRef } from 'react';
import { barLabel } from '../lib/candles';
import { chartShape, daySentence, fillDays, gapPieces, gapPoints, indexAt, standingSentence, type BookOrder, type NavPoint } from '../lib/bookReplay';
import { useReplay } from '../lib/useReplay';
import { StockLink } from './StockDrawer';
import { TimeScrubber } from './ui/TimeScrubber';

const W = 1000;
const H = 320;

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');
const signed = (v: number) => `${v >= 0 ? '+' : '−'}${Math.abs(v).toFixed(2)}%`;

export function BookReplay({ nav, orders }: { nav: NavPoint[]; orders: BookOrder[] | undefined }) {
  const replay = useReplay(nav.length);
  // True once a day has been clicked, tapped or dragged to; "Back to now" and the replay clear it.
  const pinned = useRef(false);
  const fills = fillDays(nav, orders);
  // The slider and its buttons choose a day on purpose, so they pin it; going back to now or replaying releases it.
  const controls = {
    ...replay,
    pick: (i: number | null) => {
      pinned.current = i !== null;
      replay.pick(i);
    },
    toggle: () => {
      pinned.current = false;
      replay.toggle();
    },
  };
  const picked = replay.index;
  const upTo = picked ?? nav.length - 1;
  const shape = chartShape(nav, W, H, 18);
  const line = (ys: number[], to: number) => ys.slice(0, to + 1).map((v, i) => `${shape.x[i].toFixed(1)},${v.toFixed(1)}`).join(' ');
  const at = nav[upTo];
  const sentence = picked === null ? standingSentence(nav) : daySentence(nav, picked, fills, day);
  const gap = at ? gapPoints(at) : 0;
  const fill = picked === null ? undefined : fills.find((f) => f.index === picked);

  const pickFrom = (e: React.PointerEvent<SVGSVGElement>) => {
    const box = e.currentTarget.getBoundingClientRect();
    if (box.width > 0) replay.pick(indexAt((e.clientX - box.left) / box.width, nav.length));
  };

  return (
    <div className="space-y-3">
      {/* A fixed minimum height, so the chart does not jump as the sentence changes. */}
      <p aria-live={replay.playing ? 'off' : 'polite'} className="min-h-[3.2em] max-w-4xl font-serif text-2xl sm:text-3xl font-medium leading-snug tracking-tight text-ink sm:min-h-[2.4em]">
        {sentence}
      </p>
      {at && (
        <p className="flex flex-wrap items-baseline gap-x-5 text-sm text-ink-dim">
          <span>
            <span aria-hidden className="mr-1.5 inline-block h-0.5 w-5 bg-ink align-middle" />
            Portfolio <span className="font-mono font-semibold tabular-nums text-ink">{signed((at.nav - 1) * 100)}</span>
          </span>
          <span>
            <span aria-hidden className="mr-1.5 inline-block w-5 border-t-2 border-dashed border-ink-mute align-middle" />
            S&amp;P 500 <span className="font-mono font-semibold tabular-nums text-ink">{signed((at.spy_nav - 1) * 100)}</span>
          </span>
          <span className={`font-mono font-semibold tabular-nums ${gap >= 0 ? 'text-positive' : 'text-negative'}`}>
            {gap >= 0 ? '▲' : '▼'} {Math.abs(gap).toFixed(2)} points {gap >= 0 ? 'ahead' : 'behind'}
          </span>
        </p>
      )}
      {nav.length > 1 && (
        <svg
          viewBox={`0 0 ${W} ${H}`}
          preserveAspectRatio="none"
          role="img"
          aria-label={`${standingSentence(nav)} Use the day slider below to read any day.`}
          className="h-[38vh] min-h-52 w-full cursor-crosshair touch-pan-y select-none"
          onPointerDown={(e) => {
            pinned.current = true;
            pickFrom(e);
          }}
          onPointerMove={(e) => {
            // A drag keeps its day. A passing mouse only previews, and never interrupts a replay or replaces a chosen day.
            if (e.buttons > 0) pickFrom(e);
            else if (e.pointerType === 'mouse' && !replay.playing && !pinned.current) pickFrom(e);
          }}
          onPointerLeave={() => {
            if (!pinned.current && !replay.playing) replay.pick(null);
          }}
        >
          {gapPieces(nav, shape, upTo).map((g, i) => (
            <polygon key={i} points={g.points} fill={g.ahead ? 'var(--positive)' : 'var(--negative)'} opacity="0.16" />
          ))}
          <polyline points={line(shape.spy, upTo)} fill="none" stroke="var(--text-muted)" strokeWidth="2" strokeDasharray="7 5" vectorEffect="non-scaling-stroke" />
          <polyline points={line(shape.book, upTo)} fill="none" stroke="var(--text-primary)" strokeWidth="2.5" strokeLinejoin="round" vectorEffect="non-scaling-stroke" />
          {fills
            .filter((f) => f.index <= upTo)
            .map((f) => (
              <line key={f.day} x1={shape.x[f.index]} x2={shape.x[f.index]} y1={H} y2={H - (f.rebalance ? 30 : 16)} stroke="var(--accent)" strokeWidth={f.rebalance ? 5 : 3} vectorEffect="non-scaling-stroke">
                <title>{`${day(f.day)}: ${f.count} orders filled${f.rebalance ? ' in a rebalance' : ''}`}</title>
              </line>
            ))}
          {picked !== null && <line x1={shape.x[upTo]} x2={shape.x[upTo]} y1="0" y2={H} stroke="var(--accent)" strokeWidth="1" vectorEffect="non-scaling-stroke" />}
        </svg>
      )}
      <div className="flex justify-between font-mono text-micro text-ink-mute">
        <span>{nav[0] ? day(nav[0].day) : ''}</span>
        <span className="hidden sm:inline">{fills.length > 0 ? 'Bars along the bottom: days with orders filled' : ''}</span>
        <span>{nav.length > 0 ? day(nav[nav.length - 1].day) : ''}</span>
      </div>
      <TimeScrubber replay={controls} count={nav.length} label="Day of the practice portfolio" valueText={at ? `${day(at.day)}: ${Math.abs(gap).toFixed(2)} points ${gap >= 0 ? 'ahead' : 'behind'}` : ''} playLabel="Play it back" />
      {fill && (
        <p className="text-sm text-ink-dim">
          Filled that day:{' '}
          {fill.orders.slice(0, 8).map((o, i) => (
            <React.Fragment key={`${o.ticker}-${i}`}>
              {i > 0 ? ', ' : ''}
              {o.action.toLowerCase()} <StockLink ticker={o.ticker} className="font-mono font-semibold text-ink hover:text-accent" />
            </React.Fragment>
          ))}
          {fill.count > 8 ? ` and ${fill.count - 8} more` : ''}.
        </p>
      )}
    </div>
  );
}

export default BookReplay;
