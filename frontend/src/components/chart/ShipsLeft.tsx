/** A hundred ships as they were in a normal year. The filled ones are the share that still passes. */

import React from 'react';

const SHIP = 'M0 5 L3 0 H23 L28 5 L23 10 H3 Z';

export function ShipsLeft({ left }: { left: number }) {
  const label = `100 ship shapes. ${Math.min(100, left)} are filled: the share of normal traffic that is left`;
  return (
    <>
      <Fleet left={left} columns={20} label={label} className="hidden sm:block" />
      <Fleet left={left} columns={10} label={label} className="sm:hidden" />
    </>
  );
}

function Fleet({ left, columns, label, className }: { left: number; columns: number; label: string; className: string }) {
  const w = columns * 36 - 8;
  const h = (100 / columns) * 24 - 14;
  return (
    <svg viewBox={`-1 -1 ${w + 2} ${h + 2}`} role="img" aria-label={label} className={`w-full ${className}`}>
      {Array.from({ length: 100 }, (_, i) => (
        <path
          key={i}
          d={SHIP}
          transform={`translate(${(i % columns) * 36} ${Math.floor(i / columns) * 24})`}
          className={i < left ? 'fill-ink' : 'fill-none stroke-tide'}
          strokeWidth={1.6}
        />
      ))}
    </svg>
  );
}
