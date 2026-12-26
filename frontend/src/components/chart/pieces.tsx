/** The parts every chart page is built from: a coloured band, the hatched "not surveyed" ending, and one square per company. */

import React from 'react';
import type { OwnershipCounts } from '../../lib/today';
import type { Unseen } from '../../lib/today';

export function Band({ id, children, className = '' }: { id?: string; children: React.ReactNode; className?: string }) {
  return (
    <section id={id} className={`on-band gutter bg-band py-11 ${className}`}>
      {children}
    </section>
  );
}

/** What was not read, on the hatching a chart uses for water nobody has sounded. */
export function Unsurveyed({ title, items, note }: { title: string; items: Unseen[]; note?: React.ReactNode }) {
  return (
    <section aria-label={title} className="unsurveyed gutter py-10">
      <div className="bg-page px-5 py-7 sm:px-8">
        <h2 className="title-3 text-ink sm:text-[32px]">{title}</h2>
        {items.length > 0 && (
          <div className="mt-5 grid gap-x-10 gap-y-5 sm:grid-cols-2 lg:grid-cols-3">
            {items.map((u) => (
              <div key={`${u.what}|${u.why}`}>
                <h3 className="text-head font-bold leading-tight text-ink">{u.what}</h3>
                <p className="mt-1 text-ink-dim">{u.why}</p>
              </div>
            ))}
          </div>
        )}
        {note && <div className="mt-4 max-w-[60em] text-ink-dim">{note}</div>}
      </div>
    </section>
  );
}

const SQUARE = 16;
const STEP = 20;

/** One square is one company, coloured by whoever owns most of it. Two drawings, so squares stay a size a thumb-sized screen can show. */
export function OwnerField({ counts }: { counts: OwnershipCounts }) {
  const label = `${counts.total} squares, one for each company. Vanguard is the largest owner of ${counts.vanguard}, BlackRock of ${counts.blackrock}, someone else of ${counts.others}`;
  return (
    <>
      <Squares counts={counts} rows={9} label={label} className="hidden sm:block" />
      <Squares counts={counts} rows={20} label={label} className="sm:hidden" />
    </>
  );
}

function Squares({ counts, rows, label, className }: { counts: OwnershipCounts; rows: number; label: string; className: string }) {
  const paths = ['', '', ''];
  for (let i = 0; i < counts.total; i++) {
    const who = i < counts.vanguard ? 0 : i < counts.vanguard + counts.blackrock ? 1 : 2;
    paths[who] += `M${Math.floor(i / rows) * STEP} ${(i % rows) * STEP}h${SQUARE}v${SQUARE}h-${SQUARE}z`;
  }
  const w = Math.ceil(counts.total / rows) * STEP - (STEP - SQUARE);
  const h = rows * STEP - (STEP - SQUARE);
  return (
    <svg viewBox={`0 0 ${w} ${h}`} role="img" aria-label={label} className={`w-full ${className}`}>
      <path d={paths[0]} className="fill-accent" />
      <path d={paths[1]} className="fill-tide" />
      <path d={paths[2]} className="fill-land" />
    </svg>
  );
}

export function OwnerKey({ counts, large = false }: { counts: OwnershipCounts; large?: boolean }) {
  const parts: [number, string, string][] = [
    [counts.vanguard, 'Vanguard', 'bg-accent'],
    [counts.blackrock, 'BlackRock', 'bg-tide'],
    [counts.others, 'Anyone else', 'bg-land'],
  ];
  return (
    <div className="grid gap-x-2" style={{ gridTemplateColumns: parts.map(([n]) => `minmax(6.75rem, ${Math.max(1, n)}fr)`).join(' ') }}>
      {parts.map(([n, who, tone]) => (
        <div key={who}>
          <div className={large ? 'title-2' : 'title-2 !text-[34px]'}>{n}</div>
          <div className="mt-1 flex items-center gap-2 text-sm">
            <span aria-hidden="true" className={`h-3 w-3 shrink-0 ${tone}`} />
            {who}
          </div>
        </div>
      ))}
    </div>
  );
}
