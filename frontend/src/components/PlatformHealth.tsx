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
    <section aria-label={title} className={`min-w-0 space-y-2 rounded-md border border-line bg-raised p-4 ${wide ? 'xl:col-span-2' : ''}`}>
      <h3 className="text-head font-semibold text-ink">{title}</h3>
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
      <h2 className="text-head font-semibold text-ink">Platform health</h2>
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
          {(data) => (
            <>
              <p className="text-sm text-ink-dim">
                {data.declared} declared, {data.never_fired} never run.
              </p>
              <ul className="max-h-72 divide-y divide-line overflow-y-auto">
                {data.mechanisms.map((m) => (
                  <li key={m.mechanism} className="flex items-baseline justify-between gap-3 py-1.5 text-xs">
                    <span className="min-w-0 truncate text-ink" title={m.mechanism}>
                      {m.describes || m.mechanism}
                    </span>
                    <span className={`shrink-0 text-micro ${m.never ? 'font-semibold text-negative' : 'text-ink-mute'}`}>
                      {m.never ? 'never run' : `${formatNumber(m.times, { decimals: 0 })} times, last ${ago(m.silent_seconds)}`}
                    </span>
                  </li>
                ))}
              </ul>
            </>
          )}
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
          {(data) =>
            data.routes.length === 0 ? (
              <p className="text-sm text-ink-dim">No requests measured since the data service started.</p>
            ) : (
              <>
                <ul className="divide-y divide-line">
                  {data.routes.map((r) => (
                    <li key={r.route} className="flex items-baseline justify-between gap-3 py-1.5 text-xs">
                      <span className="min-w-0 truncate font-mono text-ink">{r.route}</span>
                      <span className="shrink-0 text-micro text-ink-mute">
                        95% within {milliseconds(r.p95_ms)}, typical {milliseconds(r.p50_ms)}, {formatNumber(r.requests, { decimals: 0 })} requests
                        {r.errors > 0 ? <span className="text-negative">, {r.errors} failed</span> : null}
                      </span>
                    </li>
                  ))}
                </ul>
                <p className="text-micro text-ink-mute">Since the data service last started, over each route&apos;s latest {data.window} requests.</p>
              </>
            )
          }
        </Block>
      </div>
    </div>
  );
}
