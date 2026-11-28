'use client';

/**
 * A stock's signals as a tug-of-war around a middle line. A bigger, filled dot has been tested here; a ring has not. Each
 * row is one kind of data. Tap a dot to read what was seen and how well it has been tested.
 */

import React, { useState } from 'react';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { fetcher } from '../lib/api';
import { lanes, STATUS_WORD, tugSentence, type TugSignal } from '../lib/tug';
import { Button } from './ui/Button';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const SIZE: Record<string, string> = { proven: 'h-5 w-5', supported: 'h-4 w-4', published: 'h-3.5 w-3.5' };

function Dot({ s, on, onPick }: { s: TugSignal; on: boolean; onPick: () => void }) {
  const up = s.direction > 0;
  const hollow = s.status === 'published';
  const color = up ? 'var(--positive)' : 'var(--negative)';
  return (
    <Button
      variant="link"
      pressed={on}
      onClick={onPick}
      aria-label={`${s.label ?? s.name}, points ${up ? 'up' : 'down'}. ${STATUS_WORD[s.status]}.`}
      title={s.label ?? s.name}
      className={`${SIZE[s.status] ?? 'h-3.5 w-3.5'} block shrink-0 rounded-full border-2 transition-transform hover:scale-125 motion-reduce:transition-none ${on ? 'scale-125 outline outline-2 outline-ink' : ''}`}
      style={{ borderColor: color, background: hollow ? 'transparent' : color }}
    >
      <span className="sr-only">{up ? 'up' : 'down'}</span>
    </Button>
  );
}

export function SignalTug({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<{ signals?: TugSignal[]; note?: string }>(`/signals/matrix/${encodeURIComponent(ticker)}`, fetcher);
  const [picked, setPicked] = useState<string | null>(null);
  if (failedWithout(error, data)) return <PanelError what={`the signals for ${ticker}`} inline onRetry={() => void mutate()} />;
  if (!data) return <LoadingLines lines={4} label={`Reading ${ticker}'s signals`} />;
  const rows = lanes(data.signals);
  const key = (s: TugSignal) => `${ticker}|${s.group}|${s.name}`;
  const chosen = rows.flatMap((r) => [...r.down, ...r.up]).find((s) => key(s) === picked) ?? null;
  return (
    <div className="space-y-2">
      <p className="text-sm font-semibold leading-snug text-ink">{tugSentence(rows)}</p>
      {rows.length > 0 && (
        <>
          <div className="grid grid-cols-2 text-micro text-ink-mute" aria-hidden>
            <span>▼ pulls down</span>
            <span className="text-right">pulls up ▲</span>
          </div>
          <ul className="space-y-1.5">
            {rows.map((r) => (
              <li key={r.group}>
                <div className="grid grid-cols-2">
                  <div className="flex min-h-6 flex-row-reverse flex-wrap items-center gap-1.5 border-r-2 border-line-strong pr-2">
                    {r.down.map((s) => (
                      <Dot key={s.name} s={s} on={picked === key(s)} onPick={() => setPicked(picked === key(s) ? null : key(s))} />
                    ))}
                  </div>
                  <div className="flex min-h-6 flex-wrap items-center gap-1.5 pl-2">
                    {r.up.map((s) => (
                      <Dot key={s.name} s={s} on={picked === key(s)} onPick={() => setPicked(picked === key(s) ? null : key(s))} />
                    ))}
                  </div>
                </div>
                <p className="text-center text-micro capitalize text-ink-mute">{r.group.replace(/_/g, ' ')}</p>
              </li>
            ))}
          </ul>
          {chosen ? (
            <div aria-live="polite" className="space-y-0.5 rounded-md border border-line-accent bg-inset p-2.5 text-xs">
              <p className="font-semibold text-ink">
                {chosen.label ?? chosen.name}
                {chosen.shown || chosen.display ? <span className="font-mono font-normal text-ink-dim"> {chosen.shown ?? chosen.display}</span> : null}
              </p>
              {(chosen.plain || chosen.note) && <p className="text-ink-dim">{chosen.plain || chosen.note}</p>}
              <p className="text-ink-mute">
                {STATUS_WORD[chosen.status]}
                {chosen.source ? `. From ${chosen.source}` : ''}
                {chosen.as_of ? `, ${chosen.as_of === 'live' ? 'live' : `as of ${chosen.as_of.slice(0, 10)}`}` : ''}.
              </p>
            </div>
          ) : (
            <p className="text-micro text-ink-mute">Tap a dot. Bigger filled dots have been tested; rings have not been tested here. Dots in one row come from the same kind of data, so they are not separate proof.</p>
          )}
        </>
      )}
    </div>
  );
}

export default SignalTug;
