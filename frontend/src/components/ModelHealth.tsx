'use client';

/**
 * Is the model still working? (/predictions/model-health; shared/utils/ic_monitor.py)
 *
 * Each night's scores, graded once their horizon passes by how well they ranked
 * what the stocks then did against SPY, beside what the walk-forward promised.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { formatPercent } from '../lib/format';
import { POLL } from './ui/DataProvider';
import { LoadingLines } from './ui/Skeleton';

interface IcObservation {
  as_of: string;
  end_day?: string;
  ic: number;
  n?: number;
}

interface HorizonHealth {
  chosen_model: string | null;
  supported: boolean;
  periods: number;
  mean_ic: number | null;
  t: number | null;
  expected_ic: number | null;
  share_positive?: number;
  recent?: IcObservation[];
  status: 'warming_up' | 'ok' | 'weak' | 'broken';
}

function IcSparkBars({ recent, expected }: { recent?: IcObservation[]; expected: number | null }) {
  if (!recent || recent.length < 2) return null;
  const maxAbs = Math.max(0.08, Math.abs(expected ?? 0), ...recent.map((r) => Math.abs(r.ic)));
  const W = 200;
  const H = 36;
  const midY = H / 2;
  const barW = Math.max(2, W / recent.length - 1);
  const expY = expected != null ? midY - (expected / maxAbs) * (midY - 3) : null;
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="mt-1.5 h-9 w-full" role="img" aria-label={`Last ${recent.length} live IC observations`}>
      <line x1={0} y1={midY} x2={W} y2={midY} stroke="var(--border-strong)" strokeWidth={0.8} />
      {expY != null && (
        <line x1={0} y1={expY} x2={W} y2={expY} stroke="var(--accent)" strokeWidth={0.9} strokeDasharray="3 3" />
      )}
      {recent.map((r, i) => {
        const x = (i / recent.length) * W;
        const bh = Math.max(1.5, (Math.abs(r.ic) / maxAbs) * (midY - 3));
        const y = r.ic >= 0 ? midY - bh : midY;
        return (
          <rect
            key={`${r.as_of}-${i}`}
            x={x}
            y={y}
            width={barW}
            height={bh}
            rx={1}
            className={r.ic >= 0 ? 'fill-positive/80' : 'fill-negative/80'}
          >
            <title>{`${r.as_of}: IC ${r.ic >= 0 ? '+' : ''}${r.ic.toFixed(3)}${r.n ? ` (n=${r.n})` : ''}`}</title>
          </rect>
        );
      })}
    </svg>
  );
}

const HORIZON_LABEL: Record<string, string> = {
  daily: 'Next day',
  weekly: 'Next week',
  monthly: 'Next month',
  weekly_trial_f: 'Next week, trial F (shadow)',
};

/** One horizon's state in a sentence. */
export function healthLine(h: HorizonHealth): string {
  const ic = (x: number | null) => (x == null ? '?' : x.toFixed(3));
  if (h.status === 'warming_up')
    return `Still collecting results (${h.periods} so far). In testing its ranking score was ${ic(h.expected_ic)}.`;
  const verdict = { ok: 'Working as promised', weak: 'Weaker than promised', broken: 'Pointing the wrong way' }[h.status];
  return `${verdict}: ranking score ${ic(h.mean_ic)} live against ${ic(h.expected_ic)} in testing (above zero helps).`;
}

interface EquityRegime {
  level: 'calm' | 'stressed' | 'panic' | null;
  multiplier?: number;
  momentum_drawdown?: number | null;
  momentum_vol_ratio?: number | null;
  bear_market?: boolean;
  as_of?: string;
}

interface NewsModel {
  samples?: number;
  days?: number;
  mean_ic?: number | null;
  t?: number | null;
  validated?: boolean;
  note?: string;
}

/** The equity-regime gauge in a sentence. */
export function regimeLine(r: EquityRegime): string {
  if (!r.level) return 'The market gauge is computed with the nightly model.';
  const dd = formatPercent(r.momentum_drawdown, { decimals: 1, from: 'ratio', fallback: '?' });
  const what = { calm: 'Calm', stressed: 'Stressed', panic: 'Panic' }[r.level];
  return `${what}: last year's best stocks are ${dd} below their recent high compared with last year's worst; the portfolio's stock bets run at ${formatPercent(r.multiplier ?? 1, { decimals: 0, from: 'ratio' })} of their normal size.`;
}

/** The news model's walk-forward in a sentence. */
export function newsLine(n: NewsModel): string {
  if (n.mean_ic == null) return n.note ?? 'Not enough headlines yet.';
  return `${n.validated ? 'In use' : 'Not in use yet'}: ranking score ${n.mean_ic.toFixed(3)} over ${n.days} test days and ${n.samples} headlines (above zero helps).`;
}

const TONE: Record<HorizonHealth['status'], string> = {
  warming_up: 'text-ink-mute',
  ok: 'text-positive',
  weak: 'text-caution',
  broken: 'text-negative',
};

export function ModelHealth() {
  const { data } = useSWR<{ horizons: Record<string, HorizonHealth> }>('/predictions/model-health', fetcher, {
    refreshInterval: POLL.slow,
  });
  const { data: regime } = useSWR<EquityRegime>('/predictions/equity-regime', fetcher, { refreshInterval: POLL.slow });
  const { data: news } = useSWR<NewsModel>('/predictions/news-model', fetcher, { refreshInterval: POLL.slow });
  return (
    <section className="bg-raised border border-line rounded-md p-4 space-y-2 text-xs">
      <h2 className="text-sm font-semibold text-ink">Is the model still working?</h2>
      <p className="text-ink-dim">
        Each night&apos;s rankings are checked once the holding period has passed: did the stocks it ranked highest
        actually do better? The &ldquo;ranking score&rdquo; measures that (zero is no better than chance), next to what the
        model managed in testing.
      </p>
      {!data ? (
        <LoadingLines />
      ) : (
        <ul className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-2">
          {Object.entries(data.horizons).map(([k, h]) => (
            <li key={k} className="rounded-md border border-line bg-inset p-2.5 space-y-1">
              <div className="flex justify-between gap-2">
                <span className="font-semibold text-ink">{HORIZON_LABEL[k] ?? k}</span>
                <span className="font-mono text-micro text-ink-mute">{h.chosen_model ?? '—'}</span>
              </div>
              <p className={TONE[h.status]}>{healthLine(h)}</p>
              <IcSparkBars recent={h.recent} expected={h.expected_ic} />
              {(h.share_positive != null || h.t != null) && (
                <div className="flex flex-wrap gap-3 font-mono text-micro tabular-nums text-ink-mute">
                  {h.share_positive != null && (
                    <span>{formatPercent(h.share_positive, { from: 'ratio', decimals: 0 })} positive</span>
                  )}
                  {h.t != null && <span>t={h.t.toFixed(2)}</span>}
                  <span>n={h.periods}</span>
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
      <dl className="grid grid-cols-1 md:grid-cols-2 gap-2">
        <div className="rounded-lg border border-line bg-inset p-2.5">
          <dt className="font-semibold text-ink">How calm is the market?</dt>
          <dd className={regime?.level === 'calm' ? 'text-positive' : regime?.level ? 'text-caution' : 'text-ink-mute'}>
            {regime ? regimeLine(regime) : 'Loading…'}
          </dd>
        </div>
        <div className="rounded-lg border border-line bg-inset p-2.5">
          <dt className="font-semibold text-ink">Do headlines predict the next session?</dt>
          <dd className={news?.validated ? 'text-positive' : 'text-ink-dim'}>{news ? newsLine(news) : 'Loading…'}</dd>
        </div>
      </dl>
    </section>
  );
}

export default ModelHealth;
