'use client';

/**
 * The honest scoreboard: every closed paper idea as a dot, right of the middle if it paid and left if it did not. A switch
 * merges each day into one dot, because calls made on the same day move together. Beneath it is the backend's comparison
 * with luck, shown as it stands, including when there is too little to judge.
 */

import React, { useState } from 'react';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { fetcher } from '../lib/api';
import { barLabel } from '../lib/candles';
import { closeTypeRows, netEquitySentence, type TradeRecord } from '../lib/tradeRecord';
import { callDots, chanceSentence, closedTrades, dayDots, swarm, tallySentence, type Chance, type LedgerTrade, type Placed, type ScoreSide } from '../lib/scoreboard';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const LIMIT = 20;
const COLUMNS = 48;
const W = 960;

const day = (iso: string) => barLabel(`${iso.slice(0, 10)}T00:00:00Z`, '1d');

const HORIZONS: [string, string][] = [
  ['all', 'All'],
  ['daily', 'Next day'],
  ['weekly', 'Next week'],
  ['monthly', 'Next month'],
  ['events', 'After big events'],
];

function Choice<T extends string>({ label, value, options, onChange }: { label: string; value: T; options: [T, string][]; onChange: (v: T) => void }) {
  return (
    <div role="group" aria-label={label} className="flex flex-wrap gap-1.5">
      {options.map(([k, text]) => (
        <Button key={k} size="sm" pressed={value === k} onClick={() => onChange(k)} className="rounded-full px-3 py-1 text-xs aria-pressed:border-accent aria-pressed:bg-accent-dim aria-pressed:text-ink">
          {text}
        </Button>
      ))}
    </div>
  );
}

/** How the practice account's positions were closed, and its value after the costs the practice account leaves out. */
function CloseTypes() {
  const record = useSWR<TradeRecord>('/predictions/trade-record', fetcher, { refreshInterval: POLL.slow });
  if (failedWithout(record.error, record.data)) return <PanelError what="the trade record" onRetry={() => void record.mutate()} />;
  if (!record.data) return <LoadingLines lines={2} label="Loading how positions were closed" />;
  const rows = closeTypeRows(record.data.close_types);
  const net = netEquitySentence(record.data.net_equity);
  return (
    <div className="space-y-2 border-t border-line pt-3">
      <h3 className="text-sm font-semibold text-ink">How the practice account closed positions, last {record.data.window_days} days</h3>
      {rows === null ? (
        <p className="text-sm text-ink-dim">This record cannot be read right now.</p>
      ) : rows.length === 0 ? (
        <p className="text-sm text-ink-dim">No closed or trimmed positions are on record yet.</p>
      ) : (
        <ul className="space-y-1">
          {rows.map((r) => (
            <li key={r.key} className="flex items-center gap-2 text-sm text-ink">
              <span className="w-48 shrink-0">{r.label}</span>
              <span className="h-2 rounded-sm bg-ink-mute" style={{ width: `${Math.max(2, r.share * 40)}%` }} aria-hidden />
              <span className="tabular-nums text-ink-dim">{r.count}</span>
            </li>
          ))}
        </ul>
      )}
      {net && <p className="text-sm text-ink-dim">{net}</p>}
    </div>
  );
}

export function Scoreboard() {
  const ledger = useSWR<{ trades: LedgerTrade[] }>('/predictions/paper-ledger', fetcher, { refreshInterval: POLL.slow });
  const record = useSWR<{ ideas?: Record<string, Chance> }>('/predictions/track-record', fetcher, { refreshInterval: POLL.slow });
  const [horizon, setHorizon] = useState('all');
  const [side, setSide] = useState<ScoreSide>('all');
  const [unit, setUnit] = useState<'calls' | 'days'>('calls');
  const [focus, setFocus] = useState<Placed | null>(null);

  const trades = closedTrades(ledger.data?.trades, horizon, side);
  const byDay = unit === 'days';
  const dots = byDay ? dayDots(trades, day) : callDots(trades, day);
  const { placed, tallest } = swarm(dots, LIMIT, COLUMNS);
  const r = byDay ? 8 : 6;
  const gap = Math.min(r * 2.1, 260 / Math.max(1, tallest));
  const H = Math.max(120, tallest * gap + 24);
  const chance = chanceSentence(record.data?.ideas?.all);
  const days = new Set(trades.map((t) => t.idea_day)).size;
  const picked = focus && placed.some((p) => p.key === focus.key) ? placed.find((p) => p.key === focus.key)! : null;
  const describe = (p: Placed) => `${p.label}: ${p.value >= 0 ? '+' : '−'}${Math.abs(p.value).toFixed(1)}% against the S&P 500 after costs.`;

  return (
    <section aria-label="Scoreboard of closed ideas" className="space-y-3 rounded-md border border-line bg-raised p-4">
      <h2 className="text-sm font-semibold text-ink">Every closed idea, one dot each</h2>
      {failedWithout(ledger.error, ledger.data) ? (
        <PanelError what="the paper ledger" onRetry={() => void ledger.mutate()} />
      ) : !ledger.data ? (
        <LoadingLines lines={4} label="Loading closed ideas" />
      ) : (
        <>
          <p aria-live="polite" className="text-lead font-semibold leading-snug text-ink">
            {tallySentence(dots, byDay)}
          </p>
          <div className="flex flex-wrap gap-x-6 gap-y-2">
            <Choice label="Holding period" value={horizon} options={HORIZONS} onChange={setHorizon} />
            <Choice
              label="Buys or bets against"
              value={side}
              options={[
                ['all', 'Both'],
                ['long', 'Buys'],
                ['short', 'Bets against'],
              ]}
              onChange={setSide}
            />
            <Choice
              label="What one dot is"
              value={unit}
              options={[
                ['calls', 'One dot per call'],
                ['days', 'One dot per day'],
              ]}
              onChange={setUnit}
            />
          </div>
          {dots.length > 0 && (
            <>
              <svg viewBox={`0 0 ${W} ${H}`} role="group" aria-label={tallySentence(dots, byDay)} className="w-full">
                <line x1={W / 2} x2={W / 2} y1="0" y2={H} stroke="var(--border-strong)" strokeWidth="1.5" />
                <line x1="0" x2={W} y1={H - 6} y2={H - 6} stroke="var(--border-subtle)" />
                {placed.map((p) => (
                  <circle
                    key={p.key}
                    cx={p.x * W}
                    cy={H - 10 - r - p.row * gap}
                    r={picked?.key === p.key ? r + 3 : r}
                    fill={p.value > 0 ? 'var(--positive)' : 'var(--negative)'}
                    fillOpacity={picked && picked.key !== p.key ? 0.35 : 0.85}
                    stroke={picked?.key === p.key ? 'var(--text-primary)' : p.clipped ? 'var(--text-muted)' : 'none'}
                    strokeWidth="1.5"
                    style={{ transition: 'cx 300ms, cy 300ms' }}
                    className="cursor-pointer motion-reduce:!transition-none"
                    onPointerEnter={() => setFocus(p)}
                    onClick={() => setFocus(p)}
                  >
                    <title>{describe(p)}</title>
                  </circle>
                ))}
              </svg>
              <div className="flex justify-between text-micro text-ink-mute">
                <span>Lost to the market (−{LIMIT}% or worse at the edge)</span>
                <span>Beat it (+{LIMIT}% or better at the edge)</span>
              </div>
              <p className="min-h-5 text-sm text-ink-dim">{picked ? describe(picked) : 'Point at or tap a dot to read it.'}</p>
            </>
          )}
          <p className="text-micro text-ink-mute">
            These are the latest closed ideas the ledger returns: {trades.length} on {days} day{days === 1 ? '' : 's'}. Ideas made on one day tend to win or lose together, so the day view is the fairer count.
          </p>
          {chance && <p className="border-t border-line pt-3 text-sm leading-relaxed text-ink">{chance}</p>}
        </>
      )}
      <CloseTypes />
    </section>
  );
}

export default Scoreboard;
