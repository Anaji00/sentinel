'use client';

/**
 * Whether the platform itself is working: quiet or refused data sources, parts that have never run, Redis memory, slow routes, what each
 * family of alert rules produced, and the weekly accuracy checks. Each block loads on its own, so one failure leaves the others readable.
 */

import React from 'react';
import useSWR from 'swr';
import { ApiError, fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber, formatPercent } from '../lib/format';
import {
  agreementLine,
  ago,
  alertMoveLine,
  memoryLine,
  milliseconds,
  retiredSources,
  sourceName,
  sourceSummary,
  sourceWhy,
  toneFor,
  troubled,
  type Funnel,
  noiseLine,
  type Latency,
  type Mechanisms,
  type Memory,
  type ModelChecks,
  type RulePlaceboReport,
  type SourceReport,
} from '../lib/platformHealth';
import { POLL } from './ui/DataProvider';
import { Fold } from './ui/Fold';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function Block<T>({ path, title, what, wide = false, children }: { path: string; title: string; what: string; wide?: boolean; children: (data: T) => React.ReactNode }) {
  const { data, error, mutate } = useSWR<T>(path, fetcher, { refreshInterval: POLL.slow });
  const refused = error instanceof ApiError && error.status === 403;
  return (
    <section aria-label={title} className={`min-w-0 space-y-2 border-t border-line py-4 ${wide ? 'xl:col-span-2' : ''}`}>
      <h3 className="text-head font-bold leading-tight text-ink">{title}</h3>
      {refused && !data ? (
        <p role="status" className="text-xs text-ink-mute">
          Your account does not have access to {what}.
        </p>
      ) : failedWithout(error, data) ? (
        <PanelError what={what} onRetry={() => void mutate()} inline />
      ) : !data ? (
        <LoadingLines lines={3} label={`Loading ${what}`} />
      ) : (
        children(data)
      )}
    </section>
  );
}

export default function PlatformHealth() {
  return (
    <div className="space-y-3">
      <h2 className="title-3 text-ink">Platform health</h2>
      <div className="grid gap-3 xl:grid-cols-2">
        <Block<SourceReport> path="/health/source-report" title="Data sources" what="the source report">
          {(data) => (
            <>
              <p className="text-sm text-ink-dim">{sourceSummary(data)}</p>
              <ul className="max-h-72 divide-y divide-line overflow-y-auto">
                {troubled(data).map((s) => (
                  <li key={`${s.source}/${s.type ?? ''}`} className="py-1.5 text-xs">
                    <div className="flex items-baseline justify-between gap-2">
                      <span className="min-w-0 truncate text-ink">{sourceName(s)}</span>
                      <span className={`shrink-0 text-micro font-semibold ${toneFor(s.status)}`}>{s.status}</span>
                    </div>
                    <p className="text-micro text-ink-mute">{sourceWhy(s)}</p>
                  </li>
                ))}
              </ul>
              {retiredSources(data).length > 0 && (
                <Fold label={`Switched off on purpose (${retiredSources(data).length})`}>
                  <ul className="divide-y divide-line">
                    {retiredSources(data).map((s) => (
                      <li key={`${s.source}/${s.type ?? ''}`} className="py-1.5 text-xs">
                        <span className="text-ink">{sourceName(s)}</span>
                        <p className="text-micro text-ink-mute">{sourceWhy(s)}</p>
                      </li>
                    ))}
                  </ul>
                </Fold>
              )}
            </>
          )}
        </Block>

        <Block<Mechanisms> path="/health/mechanisms" title="Parts that should be running" what="the list of mechanisms">
          {(data) => {
            const neverFired = data.mechanisms.filter((m) => m.never);
            const active = data.mechanisms.filter((m) => !m.never);
            return (
              <>
                <p className="text-sm text-ink-dim">
                  {data.declared} declared,{' '}
                  <span className={data.never_fired > 0 ? 'font-semibold text-negative' : ''}>
                    {data.never_fired} never run
                  </span>
                  .
                </p>
                {neverFired.length > 0 && (
                  <div className="rounded border border-negative/30 bg-negative/5 px-2.5 py-2 space-y-1">
                    <div className="text-micro font-semibold text-negative">Pinned: never fired</div>
                    <ul className="divide-y divide-line/60">
                      {neverFired.map((m) => (
                        <li key={m.mechanism} className="flex items-baseline justify-between gap-3 py-1 text-xs">
                          <span className="min-w-0 truncate text-ink" title={m.mechanism}>
                            {m.describes || m.mechanism}
                          </span>
                          <span className="shrink-0 text-micro font-semibold text-negative">never run</span>
                        </li>
                      ))}
                    </ul>
                  </div>
                )}
                {active.length > 0 && (
                  <ul className="max-h-72 divide-y divide-line overflow-y-auto">
                    {active.map((m) => (
                      <li key={m.mechanism} className="flex items-baseline justify-between gap-3 py-1.5 text-xs">
                        <span className="min-w-0 truncate text-ink" title={m.mechanism}>
                          {m.describes || m.mechanism}
                        </span>
                        <span className="shrink-0 text-micro text-ink-mute">
                          {formatNumber(m.times, { decimals: 0 })} times, last {ago(m.silent_seconds)}
                        </span>
                      </li>
                    ))}
                  </ul>
                )}
              </>
            );
          }}
        </Block>

        <Block<ModelChecks> path="/health/model-checks" title="Weekly accuracy checks" what="the weekly checks">
          {(data) => (
            <div className="space-y-2 text-xs">
              <div>
                <div className="text-ink">Expected size of a move after an alert</div>
                <p className="text-micro text-ink-dim">{data.alert_move ? alertMoveLine(data.alert_move) : 'No check stored yet.'}</p>
              </div>
              {data.extraction ? (
                <ul className="divide-y divide-line">
                  {data.extraction.checks.map((c) => (
                    <li key={c.key} className="py-1.5">
                      <div className="text-ink">{c.label}</div>
                      <p className="text-micro text-ink-dim">{agreementLine(c)}</p>
                    </li>
                  ))}
                </ul>
              ) : (
                <p className="text-micro text-ink-dim">No text-reading check stored yet.</p>
              )}
              <p className="text-micro text-ink-mute">Agreement between two models is not proof that either is right.</p>
              {data.unreadable.length > 0 && (
                <p role="status" className="text-micro text-caution">
                  Stored but unreadable: {data.unreadable.join(', ').replace(/_/g, ' ')}.
                </p>
              )}
            </div>
          )}
        </Block>

        <Block<Memory> path="/health/redis" title="Live cache memory" what="the cache reading">
          {(data) => (
            <>
              <p className="text-sm text-ink-dim">{memoryLine(data)}</p>
              {data.alarms.map((a) => (
                <p key={a} role="status" className="text-xs text-caution">
                  {a}
                </p>
              ))}
            </>
          )}
        </Block>

        <Block<Funnel> path="/health/correlation-funnel" title="Alerts by rule family, last 7 days" what="the rule family counts" wide>
          {(data) =>
            data.families.length === 0 ? (
              <p className="text-sm text-ink-dim">No rule matches in this period.</p>
            ) : (
              <div className="max-h-80 overflow-auto">
                {noiseLine(data) && <p className="mb-2 text-xs text-ink-dim">{noiseLine(data)}</p>}
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-line text-ink-mute">
                      <th className="py-1 pr-3 font-medium">Family</th>
                      <th className="py-1 pr-3 text-right font-medium">Matches</th>
                      <th className="py-1 pr-3 text-right font-medium">Share</th>
                      <th className="py-1 pr-3 text-right font-medium" title="Recorded only; never sent as an alert">Watch</th>
                      <th className="py-1 pr-3 text-right font-medium">Alert</th>
                      <th className="py-1 pr-3 text-right font-medium">Elevated</th>
                      <th className="py-1 text-right font-medium">Rules</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.families.map((f) => (
                      <tr key={f.family} className="border-b border-line text-ink">
                        <td className="py-1 pr-3">
                          {f.family.replace(/_/g, ' ')}
                          {f.graded_noise && (
                            <span className="ml-2 text-ink-mute" title="Graded as not preceding bigger moves; held at the Alert tier or below">
                              graded noise
                            </span>
                          )}
                        </td>
                        <td className="py-1 pr-3 text-right font-mono">{formatNumber(f.correlations, { decimals: 0 })}</td>
                        <td className="py-1 pr-3 text-right font-mono">{formatPercent(f.share, { from: 'ratio', decimals: 1, fallback: 'n/a' })}</td>
                        <td className="py-1 pr-3 text-right font-mono">{formatNumber(f.tier1, { decimals: 0 })}</td>
                        <td className="py-1 pr-3 text-right font-mono">{formatNumber(f.tier2, { decimals: 0 })}</td>
                        <td className="py-1 pr-3 text-right font-mono">{formatNumber(f.tier3, { decimals: 0 })}</td>
                        <td className="py-1 text-right font-mono">{f.rules}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )
          }
        </Block>

        <Block<Latency> path="/health/latency?limit=10" title="Slowest data requests" what="the response times" wide>
          {(data) => {
            if (data.routes.length === 0) {
              return <p className="text-sm text-ink-dim">No requests measured since the data service started.</p>;
            }
            const scaleMax = Math.max(
              data.slow_ms * 1.2,
              ...data.routes.map((r) => Math.max(r.p95_ms, r.max_ms ?? 0)),
              1,
            );
            const slowPct = Math.min(100, (data.slow_ms / scaleMax) * 100);
            return (
              <>
                <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-micro text-ink-mute">
                  <span className="inline-flex items-center gap-1.5"><span className="h-2 w-2 rounded-full bg-accent" /> p50</span>
                  <span className="inline-flex items-center gap-1.5"><span className="h-2 w-2 rounded-full bg-caution" /> p95</span>
                  <span className="inline-flex items-center gap-1.5"><span className="h-2 w-2 rounded-full bg-negative" /> max</span>
                  <span>Tick: slow threshold ({milliseconds(data.slow_ms)})</span>
                </div>
                <ul className="divide-y divide-line">
                  {data.routes.map((r) => {
                    const p50Pct = Math.min(100, (r.p50_ms / scaleMax) * 100);
                    const p95Pct = Math.min(100, (r.p95_ms / scaleMax) * 100);
                    const maxVal = r.max_ms ?? r.p95_ms;
                    const maxPct = Math.min(100, (maxVal / scaleMax) * 100);
                    return (
                      <li key={r.route} className="space-y-1 py-2 text-xs">
                        <div className="flex flex-wrap items-baseline justify-between gap-3">
                          <span className="min-w-0 truncate font-mono text-ink">{r.route}</span>
                          <span className="shrink-0 text-micro text-ink-mute">
                            95% within {milliseconds(r.p95_ms)}, typical {milliseconds(r.p50_ms)}
                            {r.max_ms != null ? `, max ${milliseconds(r.max_ms)}` : ''}, {formatNumber(r.requests, { decimals: 0 })} requests
                            {r.errors > 0 ? <span className="text-negative">, {r.errors} failed</span> : null}
                          </span>
                        </div>
                        <div className="relative h-3 w-full rounded-full bg-inset" aria-hidden="true">
                          <div
                            className="absolute inset-y-0 w-px bg-caution/70"
                            style={{ left: `${slowPct}%` }}
                            title={`Slow threshold ${milliseconds(data.slow_ms)}`}
                          />
                          <div
                            className="absolute top-1/2 h-0.5 -translate-y-1/2 bg-line-strong"
                            style={{ left: `${p50Pct}%`, width: `${Math.max(0.5, maxPct - p50Pct)}%` }}
                          />
                          <span
                            className="absolute top-1/2 h-2 w-2 -translate-x-1/2 -translate-y-1/2 rounded-full bg-accent"
                            style={{ left: `${p50Pct}%` }}
                          />
                          <span
                            className={`absolute top-1/2 h-2 w-2 -translate-x-1/2 -translate-y-1/2 rounded-full ${r.p95_ms >= data.slow_ms ? 'bg-negative' : 'bg-caution'}`}
                            style={{ left: `${p95Pct}%` }}
                          />
                          {r.max_ms != null && (
                            <span
                              className="absolute top-1/2 h-1.5 w-1.5 -translate-x-1/2 -translate-y-1/2 rounded-full bg-negative"
                              style={{ left: `${maxPct}%` }}
                            />
                          )}
                        </div>
                      </li>
                    );
                  })}
                </ul>
                <p className="text-micro text-ink-mute">Since the data service last started, over each route&apos;s latest {data.window} requests.</p>
              </>
            );
          }}
        </Block>

        <Block<RulePlaceboReport> path="/health/rule-placebo?days=30" title="Rule check: real matches vs shifted-time placebo" what="the placebo checks" wide>
          {(data) => {
            const maxVal = Math.max(1, ...data.rules.map((r) => Math.max(r.matched, r.matched_placebo)));
            return (
              <div className="space-y-3 text-xs">
                <div className="flex flex-wrap items-center justify-between gap-2 rounded border border-line bg-inset/60 px-3 py-2 text-micro">
                  <span className="text-ink-dim">
                    Rarity ledger: <strong className="font-mono text-ink">{formatNumber(data.rarity.total_checked, { decimals: 0 })}</strong> checked,{' '}
                    <strong className="font-mono text-ink">{formatNumber(data.rarity.rare_count, { decimals: 0 })}</strong> rare
                    {data.rarity.median_weeks_checked != null ? ` (median ${data.rarity.median_weeks_checked} weeks)` : ''}.
                  </span>
                  {data.rarity.warming_up ? (
                    <span className="rounded border border-caution/40 bg-caution/10 px-2 py-0.5 font-mono text-caution">
                      Warming up until {data.rarity.warming_up_until}
                    </span>
                  ) : (
                    <span className="font-mono text-positive">Rarity window full</span>
                  )}
                </div>
                {data.rules.length === 0 ? (
                  <p className="text-ink-mute">No shifted-time placebo counts stored in the last {data.days} days.</p>
                ) : (
                  <ul className="divide-y divide-line">
                    {data.rules.slice(0, 12).map((r) => {
                      const realPct = Math.min(100, (r.matched / maxVal) * 100);
                      const placeboPct = Math.min(100, (r.matched_placebo / maxVal) * 100);
                      const liftTone =
                        r.lift == null ? 'text-ink-mute' : r.lift >= 1.5 ? 'text-positive' : r.lift < 1 ? 'text-negative' : 'text-caution';
                      return (
                        <li key={r.rule_id} className="space-y-1 py-2">
                          <div className="flex flex-wrap items-baseline justify-between gap-2">
                            <span className="min-w-0 truncate font-medium text-ink" title={r.rule_id}>
                              {r.rule_name.replace(/_/g, ' ')}
                            </span>
                            <span className="shrink-0 font-mono text-micro tabular-nums text-ink-dim">
                              real <strong className="text-ink">{r.matched}</strong> vs placebo <strong className="text-ink">{r.matched_placebo}</strong>
                              {r.lift != null && <span className={`ml-2 font-semibold ${liftTone}`}>{r.lift.toFixed(2)}x</span>}
                            </span>
                          </div>
                          <div className="space-y-1" aria-hidden="true">
                            <div className="h-1.5 w-full overflow-hidden rounded-full bg-inset">
                              <div className="h-full rounded-full bg-accent" style={{ width: `${Math.max(r.matched > 0 ? 2 : 0, realPct)}%` }} />
                            </div>
                            <div className="h-1.5 w-full overflow-hidden rounded-full bg-inset">
                              <div className="h-full rounded-full bg-ink-mute/50" style={{ width: `${Math.max(r.matched_placebo > 0 ? 2 : 0, placeboPct)}%` }} />
                            </div>
                          </div>
                        </li>
                      );
                    })}
                  </ul>
                )}
                {data.unavailable.length > 0 && (
                  <p className="text-micro text-caution">Could not read: {data.unavailable.join(', ')}.</p>
                )}
              </div>
            );
          }}
        </Block>
      </div>
    </div>
  );
}
