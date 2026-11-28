'use client';

/**
 * "Who owns your day": tap the brands you use and lines run from each to the managers holding the most of the company behind
 * it. The same few names visibly gather the lines. The picks stay in this browser.
 */

import React, { useState, useSyncExternalStore } from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { BRANDS, MAX_PICKS, ownerFlow, periodSpan, readPicks, revealSentence, type Holder, type Picked } from '../lib/yourDay';
import { readStored, subscribeStored, writeStored } from '../lib/yourDayStore';
import { Button } from './ui/Button';
import { LoadingLines } from './ui/Skeleton';

async function loadHolders(tickers: string[]): Promise<Record<string, Holder[] | null>> {
  const rows = await Promise.all(
    tickers.map(async (t) => {
      try {
        const r = (await fetcher(`/ownership/holders/${t}`)) as { holders?: Holder[] };
        return [t, r.holders ?? []] as const;
      } catch {
        return [t, null] as const;
      }
    }),
  );
  return Object.fromEntries(rows);
}

const ROW = 40;
const W = 900;

export function WhoOwnsYourDay() {
  const raw = useSyncExternalStore(subscribeStored, readStored, () => '[]');
  const picks = readPicks(raw);
  const { data } = useSWR(picks.length ? ['your-day', ...picks] : null, () => loadHolders(picks), { revalidateOnFocus: false, keepPreviousData: true });
  const [lit, setLit] = useState<string | null>(null);

  const picked: Picked[] = picks.filter((t) => data && t in data).map((t) => ({ brand: BRANDS.find((b) => b.ticker === t)!, holders: data![t] }));
  const flow = ownerFlow(picked);
  const loading = picks.length > picked.length;
  const owners = flow.owners.slice(0, 8);
  const H = Math.max(flow.brands.length, owners.length, 1) * ROW + 10;
  const place = (i: number, n: number) => ((i + 0.5) * H) / Math.max(1, n);
  // A lit owner that is no longer on screen would dim every line, so a change of picks clears it.
  const change = (next: string[]) => {
    setLit(null);
    writeStored(next);
  };
  const toggle = (t: string) => change(picks.includes(t) ? picks.filter((x) => x !== t) : [...picks, t].slice(0, MAX_PICKS));

  return (
    <div className="space-y-4 rounded-md border border-line bg-raised p-5">
      <p aria-live="polite" className="min-h-[2.8em] text-lead font-semibold leading-snug text-ink">
        {loading ? 'Looking up who holds them…' : revealSentence(flow)}
      </p>
      <div role="group" aria-label="Brands you use" className="flex flex-wrap gap-1.5">
        {BRANDS.map((b) => {
          const on = picks.includes(b.ticker);
          return (
            <Button key={b.ticker} size="sm" pressed={on} disabled={!on && picks.length >= MAX_PICKS} onClick={() => toggle(b.ticker)} className="rounded-full px-3 py-1 text-xs aria-pressed:border-civic aria-pressed:bg-civic-dim aria-pressed:text-ink">
              {b.name}
            </Button>
          );
        })}
        {picks.length > 0 && (
          <Button variant="link" onClick={() => change([])} className="px-2 text-xs">
            Clear
          </Button>
        )}
      </div>
      {loading && picked.length === 0 && <LoadingLines lines={4} label="Looking up the holders" />}
      {flow.brands.length > 0 && (
        <div className="overflow-x-auto">
          <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={revealSentence(flow)} className="w-full min-w-[34rem]">
            {flow.brands.map((b, i) =>
              b.holders.map((h) => {
                const j = owners.findIndex((o) => o.id === h.filer_id);
                if (j < 0) return null;
                const y0 = place(i, flow.brands.length);
                const y1 = place(j, owners.length);
                const dim = lit != null && lit !== h.filer_id;
                return (
                  <path key={`${b.ticker}-${h.filer_id}`} d={`M170 ${y0} C 380 ${y0}, 400 ${y1}, 610 ${y1}`} fill="none" stroke="var(--civic, var(--accent))" strokeWidth={Math.max(1.5, (h.pct_outstanding ?? 0) * 0.9)} strokeOpacity={dim ? 0.08 : 0.45} style={{ transition: 'stroke-opacity 200ms' }}>
                    <title>{`${h.filer} holds ${(h.pct_outstanding ?? 0).toFixed(1)}% of the company behind ${b.name}`}</title>
                  </path>
                );
              }),
            )}
            {flow.brands.map((b, i) => (
              <text key={b.ticker} x="162" y={place(i, flow.brands.length) + 5} textAnchor="end" fontSize="15" fontWeight="600" fill="var(--text-primary)">
                {b.name}
              </text>
            ))}
            {owners.map((o, j) => (
              <g key={o.id} onPointerEnter={() => setLit(o.id)} onPointerLeave={() => setLit(null)} onClick={() => setLit(lit === o.id ? null : o.id)} className="cursor-pointer">
                <rect x="612" y={place(j, owners.length) - 15} width="286" height="30" fill="transparent" />
                <text x="620" y={place(j, owners.length) + 5} fontSize="15" fill={lit != null && lit !== o.id ? 'var(--text-muted)' : 'var(--text-primary)'}>
                  {o.name} <tspan fill="var(--text-muted)" fontSize="13">({o.links})</tspan>
                </text>
              </g>
            ))}
          </svg>
        </div>
      )}
      {flow.missing.length > 0 && <p className="text-micro text-caution">No holdings on file, or they could not be read, for: {flow.missing.join(', ')}.</p>}
      <p className="text-micro text-ink-mute">
        Each brand shows its three largest holders among the large investment managers we track. Founders, families and company insiders are not in these filings, even when they control the company. Much of what is shown is index-fund money held for other people. {periodSpan(picked)} Your picks stay in this browser.
      </p>
    </div>
  );
}

export default WhoOwnsYourDay;
