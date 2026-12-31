'use client';

/**
 * How much of each hosted model's free allowance has been used, so a slow or missing answer can be traced to a limit
 * rather than guessed at. Most used first, as the route returns them.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatCompact, formatNumber } from '../lib/format';
import { quotaLine, quotaTone, type QuotaModel, type QuotaResponse } from '../lib/heldBack';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function Meter({ label, used, limit }: { label: string; used: number | null | undefined; limit: number | null | undefined }) {
  const u = used ?? 0;
  const pct = limit && limit > 0 ? Math.min(100, (u / limit) * 100) : null;
  const tone = pct == null ? 'bg-line' : pct >= 100 ? 'bg-negative' : pct >= 80 ? 'bg-caution' : 'bg-positive';
  const fmt = (n: number) => (n >= 1000 ? formatCompact(n, { decimals: 1 }) : formatNumber(n, { decimals: 0 }));
  return (
    <div className="space-y-1">
      <div className="flex items-baseline justify-between gap-1 font-mono text-micro tabular-nums">
        <span className="text-ink-mute">{label}</span>
        <span className="text-ink-dim">
          {limit && limit > 0 ? `${fmt(u)}/${fmt(limit)}` : `${fmt(u)} / no cap`}
        </span>
      </div>
      <div className="relative h-1.5 w-full overflow-hidden rounded-full bg-inset" aria-hidden="true">
        {pct != null && <div className={`h-full rounded-full ${tone}`} style={{ width: `${Math.max(u > 0 ? 3 : 0, pct)}%` }} />}
        <div className="absolute inset-y-0 left-[80%] w-px bg-line-strong" title="80% warning threshold" />
      </div>
    </div>
  );
}

function cooldownLabel(seconds: number | null | undefined): string | null {
  if (!seconds || seconds <= 0) return null;
  return seconds >= 120 ? `cooldown ${Math.round(seconds / 60)}m` : `cooldown ${seconds}s`;
}

function QuotaRow({ m }: { m: QuotaModel }) {
  const cd = cooldownLabel(m.cooling_down_seconds);
  return (
    <li className="space-y-2 border-t border-line/60 pt-2.5 first:border-t-0 first:pt-0 text-xs">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <span className="min-w-0 truncate font-mono text-ink">
          {m.model} <span className="text-micro text-ink-mute">({m.provider})</span>
        </span>
        <span className="flex shrink-0 items-center gap-2 text-micro">
          {cd && (
            <span className="rounded border border-caution/40 bg-caution/10 px-1.5 py-0.5 font-mono tabular-nums text-caution">
              {cd}
            </span>
          )}
          <span className={`font-semibold ${quotaTone(m)}`}>{m.status}</span>
        </span>
      </div>
      {m.status !== 'no key set' && (
        <div className="grid grid-cols-2 gap-x-4 gap-y-2 sm:grid-cols-4">
          <Meter label="RPM" used={m.requests_this_minute} limit={m.requests_per_minute_limit} />
          <Meter label="TPM" used={m.tokens_this_minute} limit={m.tokens_per_minute_limit} />
          <Meter label="RPD" used={m.requests_today} limit={m.requests_per_day_limit} />
          <Meter label="TPD" used={m.tokens_today} limit={m.tokens_per_day_limit} />
        </div>
      )}
      <p className="text-micro text-ink-dim">
        {quotaLine(m)}
        {m.share_of_limit_used != null && m.status !== 'no key set' && <> {formatNumber(m.share_of_limit_used * 100, { decimals: 0 })}% of its strictest limit used.</>}
      </p>
    </li>
  );
}

export default function ModelQuota() {
  const { data, error } = useSWR<QuotaResponse>('/health/model-quota', fetcher, { refreshInterval: POLL.standard });

  return (
    <section aria-label="Free model allowance" className="space-y-2 border-t border-line py-4">
      <h3 className="text-head font-bold leading-tight text-ink">Free model allowance</h3>
      {failedWithout(error, data) ? (
        <PanelError what="the model allowance" inline />
      ) : !data ? (
        <LoadingLines lines={3} label="Loading the model allowance" />
      ) : data.models.length === 0 ? (
        <p role="status" className="text-xs text-ink-mute">
          {data.note ?? 'No models are tracked.'}
        </p>
      ) : (
        <ul className="space-y-2.5">
          {data.models.map((m) => (
            <QuotaRow key={`${m.provider}/${m.model}`} m={m} />
          ))}
        </ul>
      )}
    </section>
  );
}
