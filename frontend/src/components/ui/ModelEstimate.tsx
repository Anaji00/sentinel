/** A scenario's overall percentage, always with whose it is: the model's own, not checked against what happened. */

import React from 'react';
import { formatNumber } from '../../lib/format';

export function ModelEstimate({ value, stacked = false }: { value: number | null | undefined; stacked?: boolean }) {
  const figure = typeof value === 'number' && Number.isFinite(value) ? `${formatNumber(value, { decimals: 0 })}%` : 'none given';
  return (
    <span className="text-micro text-ink-dim" title="The model gave this figure itself. It has not been checked against what happened, so it is not the odds.">
      <span className={stacked ? 'block' : ''}>Model&apos;s own estimate, not checked: </span>
      <span className="font-semibold text-ink">{figure}</span>
    </span>
  );
}

export default ModelEstimate;
