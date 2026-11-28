'use client';

/**
 * The card under a price chart: what happened in the stretch someone dragged across, or what is recorded on a tapped bar.
 * The S&P 500 over the same bars is asked for only once a stretch is picked.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { barLabel, cleanBars, rangeRequest, type Bar, type CandleResponse, type FrameKey, type RangeKey } from '../lib/candles';
import { chartWindow, windowSentence } from '../lib/chartWindow';
import { KIND_WORD, type PlacedEvent } from '../lib/events';
import { Button } from './ui/Button';

export function ChartStretch({ ticker, rangeKey, frame, bars, placed, a, b, onClear }: { ticker: string; rangeKey: RangeKey; frame: FrameKey; bars: readonly Bar[]; placed: readonly PlacedEvent[]; a: number; b: number; onClear: () => void }) {
  const stretched = a !== b;
  const { data: market } = useSWR<CandleResponse>(stretched && ticker !== 'SPY' ? `/radar/candles/SPY?range=${rangeRequest(rangeKey).ask}&warmup=0` : null, fetcher, { revalidateOnFocus: false });
  const win = stretched ? chartWindow(bars, placed, a, b, frame, market ? cleanBars(market.candles) : null) : null;
  const events = win ? win.events : placed.filter((e) => e.i === a);
  if (!win && events.length === 0) return null;
  return (
    <div aria-live="polite" className="space-y-1.5 rounded-md border border-line-accent bg-inset p-3">
      <div className="flex items-start justify-between gap-3">
        <p className="text-sm leading-relaxed text-ink">
          {win ? windowSentence(win, ticker, barLabel(bars[win.from].ts, frame), barLabel(bars[win.to].ts, frame)) : `Recorded on ${barLabel(bars[a].ts, frame)}:`}
        </p>
        <Button variant="link" onClick={onClear} className="text-micro">
          Clear
        </Button>
      </div>
      <ul className="space-y-1">
        {events.slice(-6).map((e) => (
          <li key={`${e.i}-${e.kind}`} className="text-xs text-ink-dim">
            <span className="font-semibold text-ink">{KIND_WORD[e.kind]}</span> {e.date}
            {e.count > 1 ? ` (${e.count})` : ''}:{' '}
            {e.url ? (
              <a href={e.url} target="_blank" rel="noopener noreferrer" className="underline underline-offset-2 hover:text-accent">
                {e.label.replace(/(^|; )Alert: /g, '$1')}
              </a>
            ) : (
              e.label.replace(/(^|; )Alert: /g, '$1')
            )}
          </li>
        ))}
      </ul>
      <p className="text-micro text-ink-mute">This shows what was recorded around the move, not what caused it.</p>
    </div>
  );
}

export default ChartStretch;
