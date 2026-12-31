'use client';

import React from 'react';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';
import { fetcher } from '../lib/api';
import { directionMark, formatNumber } from '../lib/format';
import { commonSpan, TAPE_KEY, tapeRows, type TapePoint, type TapeRow } from '../lib/tape';
import { POLL } from './ui/DataProvider';
import { InlineSpark } from './ui/InlineSpark';
import { flashClass, useFlash } from './ui/useFlash';

function Quote({ row, shared, points }: { row: TapeRow; shared: string; points?: TapePoint[] }) {
  const flash = useFlash(row.price);
  const move = row.changePct ?? row.changePoints;
  const tone = move == null || move === 0 ? 'text-ink-mute' : move > 0 ? 'text-positive' : 'text-negative';
  const prices = (points ?? []).map((p) => p.price).filter((v) => Number.isFinite(v) && v > 0);
  return (
    <span className="flex shrink-0 items-center gap-1.5 font-mono text-xs tabular">
      <span className="text-ink-dim">{row.symbol}</span>
      {prices.length >= 2 && <InlineSpark closes={prices} w={42} h={16} />}
      <span className={`rounded px-1 text-ink ${flashClass(flash)}`}>
        {formatNumber(row.price, { decimals: row.price >= 1000 ? 0 : 2 })}
      </span>
      {move != null && (
        <span className={tone}>
          {directionMark(move)} {formatNumber(Math.abs(move), { decimals: 2 })}
          {row.changePct != null ? '%' : ' pts'}
        </span>
      )}
      {row.span && row.span !== shared && <span className="font-sans text-micro text-ink-mute">over {row.span}</span>}
    </span>
  );
}

/** A strip of the latest prices pinned above every Markets view, saying how long its moves cover. */
export function LiveTape() {
  const { data, error, mutate } = useSWR<{ series: Record<string, TapePoint[]> }>(TAPE_KEY, fetcher, { refreshInterval: POLL.live });
  const rows = tapeRows(data?.series);
  const shared = commonSpan(rows);
  return (
    <div
      aria-label="Latest prices"
      title="Latest price, and the change across the most recent readings. It is not the change for the day."
      // shrink-0: the page is a flex column, and the tape shrank to its own
      // scrollbar (18px) with every price hidden.
      className="flex shrink-0 items-center gap-6 overflow-x-auto border-t border-line py-2"
    >
      <span className="shrink-0 text-micro font-semibold text-ink-mute">{shared ? `Moves over the last ${shared} of readings` : 'Latest prices'}</span>
      {rows.length === 0 ? (
        failedWithout(error, data) ? (
          <PanelError inline what="prices" onRetry={() => void mutate()} />
        ) : (
          <span className="text-xs text-ink-mute">Waiting for prices…</span>
        )
      ) : (
        rows.map((r) => <Quote key={r.symbol} row={r} shared={shared} points={data?.series?.[r.symbol]} />)
      )}
    </div>
  );
}

export default LiveTape;
