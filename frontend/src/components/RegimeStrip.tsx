'use client';

/**
 * One sentence on Today about whether the market may have just changed regime. Display only: nothing sizes or trades by it,
 * and the sentence says so. It stays hidden until the nightly gauge has a probability, so a missing reading never looks calm.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { formatDate } from '../lib/format';
import { regimeStripView, type RegimeReading } from '../lib/regimeStrip';
import { POLL } from './ui/DataProvider';

const HOVER_CHANCE = "changepoint_p3: the model's estimate that SPY's daily returns changed regime within their last 3 readings. Higher means a change is more likely.";
const HOVER_MEMORY = 'cov_halflife_mult: above about 65%, the models halve how long they remember older data when estimating risk. That is how they work, not advice.';

export function RegimeStrip() {
  const { data } = useSWR<RegimeReading>('/predictions/equity-regime', fetcher, { refreshInterval: POLL.slow });
  const view = regimeStripView(data, new Date());
  if (!view) return null;
  return (
    <p aria-label="Regime change reading, record only" className="max-w-3xl text-sm leading-relaxed text-ink-dim">
      <span className="font-semibold text-ink">Recorded only.</span> The chance that SPY just changed regime is{' '}
      <span title={HOVER_CHANCE} className="font-mono font-semibold tabular-nums text-ink">
        {view.chance}
      </span>
      {view.memory ? (
        <>
          , and <span title={HOVER_MEMORY}>{view.memory}</span>
        </>
      ) : null}
      . Nothing sizes or trades by this. As of {formatDate(view.asOf)}
      {view.stale ? <span className="text-caution">, which is out of date: the nightly reading has not caught up</span> : null}.
    </p>
  );
}

export default RegimeStrip;
