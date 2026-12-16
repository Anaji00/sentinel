'use client';

/**
 * How loud each kind of data has been, day by day, against its own usual level: a heat strip for the last 30 days, by kind of
 * data or by sector of the stocks named. Play replays the month a day at a time. Read from the subject board's daily counts.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import {
  byDay,
  cellWords,
  dayRange,
  heat,
  heatClass,
  kindWord,
  latestDay,
  loudestFirst,
  SECTOR_COUNTING_CHANGE,
  type Pulse,
} from '../lib/story';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

type View = 'kinds' | 'sectors';
const DAYS = 30;
const STEP_MS = 180;

export function PulseGrid({ data, view, shown }: { data: Pulse; view: View; shown: number }) {
  const last = React.useMemo(() => latestDay(data), [data]);
  const days = React.useMemo(() => (last ? dayRange(DAYS, last) : []), [last]);
  const lanes = React.useMemo(
    () =>
      loudestFirst(view === 'kinds' ? data.kinds : data.sectors).map((l) => ({
        kind: l.kind,
        cells: byDay(l),
      })),
    [data, view],
  );
  const [picked, setPicked] = React.useState<{ kind: string; day: string } | null>(null);
  const label = (k: string) => (view === 'kinds' ? kindWord(k) : k);
  if (lanes.length === 0 || days.length === 0)
    return <p className="text-xs text-ink-mute">No daily counts stored yet.</p>;
  return (
    <div className="space-y-2">
      <div
        className="space-y-px"
        role="grid"
        aria-label={`The last ${DAYS} days, ${view === 'kinds' ? 'by kind of data' : 'by sector'}`}
      >
        {lanes.map((l) => (
          <div key={l.kind} role="row" className="flex items-center gap-2">
            <span role="rowheader" className="w-36 shrink-0 truncate text-micro text-ink-dim">
              {label(l.kind)}
            </span>
            <div className="flex h-3.5 flex-1 gap-px">
              {days.map((d, i) => {
                const c = l.cells.get(d);
                const visible = i < shown;
                const isPicked = picked?.kind === l.kind && picked.day === d;
                return (
                  <span
                    role="gridcell"
                    tabIndex={0}
                    key={d}
                    aria-label={`${d}, ${cellWords(l.kind, c).replace(kindWord(l.kind), label(l.kind))}`}
                    onClick={() => setPicked(isPicked ? null : { kind: l.kind, day: d })}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        setPicked(isPicked ? null : { kind: l.kind, day: d });
                      }
                    }}
                    className={`flex-1 rounded-[1px] transition-opacity duration-200 ${visible ? 'opacity-100' : 'opacity-0'} ${
                      c ? heatClass(heat(c)) : ''
                    } ${isPicked ? 'ring-1 ring-accent' : ''} ${
                      view === 'sectors' && d === SECTOR_COUNTING_CHANGE
                        ? 'border-l-2 border-ink'
                        : ''
                    } cursor-pointer`}
                  />
                );
              })}
            </div>
          </div>
        ))}
      </div>
      <div className="flex justify-between pl-[9.5rem] text-micro text-ink-mute">
        <span>{days[0]}</span>
        <span>{days[days.length - 1]}</span>
      </div>
      {picked && (
        <p className="text-xs text-ink" role="status">
          {picked.day}:{' '}
          {cellWords(
            picked.kind,
            lanes.find((l) => l.kind === picked.kind)?.cells.get(picked.day),
          ).replace(kindWord(picked.kind), label(picked.kind))}
          {view === 'sectors' ? ' (records naming stocks in this sector)' : ''}.
        </p>
      )}
    </div>
  );
}

export function MarketPulse() {
  const { data, error, mutate } = useSWR<Pulse>(`/stocks/pulse?days=${DAYS}`, fetcher, {
    refreshInterval: POLL.rare,
  });
  const [view, setView] = React.useState<View>('kinds');
  const [shown, setShown] = React.useState(DAYS);
  const playing = shown < DAYS;
  React.useEffect(() => {
    if (!playing) return;
    const id = window.setTimeout(() => setShown((n) => n + 1), STEP_MS);
    return () => window.clearTimeout(id);
  }, [playing, shown]);
  return (
    <section
      aria-label="How loud each kind of data has been"
      className="space-y-2 border-t border-line pt-4"
    >
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="text-xs font-semibold uppercase tracking-[0.08em] text-ink-mute">
          The month in data
        </h2>
        <div className="flex flex-wrap gap-1">
          <Button
            size="sm"
            pressed={view === 'kinds'}
            variant={view === 'kinds' ? 'secondary' : 'outline'}
            onClick={() => setView('kinds')}
          >
            By kind
          </Button>
          <Button
            size="sm"
            pressed={view === 'sectors'}
            variant={view === 'sectors' ? 'secondary' : 'outline'}
            onClick={() => setView('sectors')}
          >
            By sector
          </Button>
          <Button size="sm" variant="outline" onClick={() => setShown(playing ? DAYS : 0)}>
            {playing ? 'Stop' : 'Replay the month'}
          </Button>
        </div>
      </div>
      {failedWithout(error, data) ? (
        <PanelError inline what="the month in data" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines lines={4} />
      ) : (
        <>
          <PulseGrid data={data} view={view} shown={shown} />
          {view === 'sectors' && (
            <p className="text-micro text-ink-mute">
              Black line, {SECTOR_COUNTING_CHANGE}: block trades, unusual price moves, insider
              trades and earnings reactions count toward sectors only from this day, so the step up
              there is the counting change, not more activity.
            </p>
          )}
          {data.unavailable.length > 0 && (
            <p className="text-micro tone-caution">
              Could not read: {data.unavailable.join(', ')}.
            </p>
          )}
        </>
      )}
      <p className="text-micro text-ink-mute">
        Darker means further above that kind&apos;s usual level for the day. A blank cell means
        nothing was stored that day, not a quiet day. Each day is counted once it is over, so the
        newest column is yesterday&apos;s.
      </p>
    </section>
  );
}

export default MarketPulse;
