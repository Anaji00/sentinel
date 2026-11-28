'use client';

/** Move the two dials and see how much the formula would put into one idea. */

import React, { useState } from 'react';
import { halfKelly, kellySentence, POSITION_CAP } from '../lib/kelly';
import { formatPercent } from '../lib/format';
import { Input } from './ui/Input';

export function KellyExample() {
  const [p, setP] = useState(55);
  const [b, setB] = useState(1.2);
  const k = halfKelly(p / 100, b);
  return (
    <section aria-label="Try the formula" className="space-y-3 rounded-md border border-line-accent bg-raised p-4">
      <h2 className="text-sm font-semibold text-ink">Try it</h2>
      <p aria-live="polite" className="min-h-[3.2em] text-lead font-semibold leading-snug text-ink">
        {kellySentence(p / 100, b)}
      </p>
      <div className="h-4 overflow-hidden rounded-full bg-inset" role="img" aria-label={`${formatPercent(k.sized, { from: 'ratio', decimals: 1 })} of the account`}>
        <div className="h-full rounded-full bg-accent transition-[width] duration-200 motion-reduce:transition-none" style={{ width: `${(k.sized / POSITION_CAP) * 100}%` }} />
      </div>
      <div className="flex justify-between text-micro text-ink-mute">
        <span>Nothing</span>
        <span>The most one position may take: {formatPercent(POSITION_CAP, { from: 'ratio', decimals: 0 })}</span>
      </div>
      <div className="grid gap-3 sm:grid-cols-2">
        <Input label={`Chance of winning: ${p}%`} type="range" min={20} max={85} value={p} onChange={(e) => setP(Number(e.target.value))} className="border-0 bg-transparent p-0 accent-[var(--accent)]" />
        <Input label={`A win pays ${b.toFixed(1)} times what a loss costs`} type="range" min={0.5} max={3} step={0.1} value={b} onChange={(e) => setB(Number(e.target.value))} className="border-0 bg-transparent p-0 accent-[var(--accent)]" />
      </div>
      <p className="text-micro text-ink-mute">An illustration of the published formula. It sizes only the quant engine&apos;s trade ideas; the paper account&apos;s book is equal-weight and does not use it.</p>
    </section>
  );
}

export default KellyExample;
