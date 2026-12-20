'use client';

/**
 * Interactive Geopolitical & Supply-Chain Shock Simulator + Live Situation Room.
 *
 * Wires two previously unexposed backend endpoints:
 *   - GET /intel/situation-room   (executive digest, macro regime, active playbooks vs debunked false alarms)
 *   - GET /intel/shock-simulator  (3-hop contagion ripple with lag windows, impact scores & natural hedges)
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { Flame, ShieldAlert, CheckCircle2, SlidersHorizontal, ArrowRight } from 'lucide-react';
import { fetcher } from '../lib/api';
import { POLL } from './ui/DataProvider';
import { CopyReceiptButton, type ReceiptPayload } from './ui/CopyReceiptButton';
import { Button } from './ui/Button';

interface ContagionNode {
  ticker: string;
  impact_score: number;
  direction: 'beneficiary' | 'exposed' | string;
  mechanism: string;
}

interface ContagionHop {
  hop: number;
  lag_window: string;
  nodes: ContagionNode[];
}

interface ShockSimResponse {
  shock: string;
  scenario_label: string;
  severity: number;
  hops: ContagionHop[];
  most_exposed: ContagionNode[];
  natural_hedges: ContagionNode[];
}

interface SituationRoomResponse {
  executive_digest?: {
    threat_posture: 'CRITICAL' | 'ELEVATED' | 'GUARDED' | 'CALM' | string;
    macro_regime: string;
    active_crisis_count: number;
    debunked_false_alarm_count: number;
    divergence_count: number;
    recommended_actions: string[];
    false_alarm_debunks: { playbook_id: string; title: string; reason: string }[];
    top_historical_analog?: { event: string; similarity: number; historical_outcome: string } | null;
  };
  macro_regime?: {
    regime: string;
    stress_score: number;
    recommended_posture: string;
    favored_styles: string[];
    drivers: string[];
  };
  data_health?: {
    health_status: string;
    sensor_coverage_pct: number;
    confidence_haircut_multiplier: number;
  };
  playbooks?: {
    active_count: number;
    debunked_count: number;
    playbooks: {
      playbook_id: string;
      title: string;
      status: string;
      confidence?: number;
      matched_signals?: string[];
      confounders?: string[];
      long_beneficiaries?: string[];
      short_or_hedge_exposures?: string[];
    }[];
  };
  osint_connected?: boolean;
}

const FLASHPOINTS: { key: string; label: string; tag: string }[] = [
  { key: 'Strait of Hormuz', label: 'Strait of Hormuz', tag: 'Oil & Tankers' },
  { key: 'Taiwan Strait', label: 'Taiwan Strait', tag: 'Semis & AI' },
  { key: 'Red Sea', label: 'Red Sea / Suez', tag: 'Container Freight' },
  { key: 'Panama Canal', label: 'Panama Canal', tag: 'LNG & Retail' },
  { key: 'NVDA', label: 'NVDA Export Shock', tag: 'Single-Name' },
  { key: 'Black Sea', label: 'Black Sea Grain', tag: 'Food & Ag' },
  { key: 'European LNG', label: 'European LNG', tag: 'Gas & Chem' },
];

function cleanSlug(s: string): string {
  return s.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase());
}

function isStockLike(sym: string): boolean {
  return /^[A-Z]{1,5}$/.test(sym);
}


const SEVERITIES = [
  { pct: 25, word: 'Mild' },
  { pct: 50, word: 'Serious' },
  { pct: 75, word: 'Severe' },
  { pct: 100, word: 'Worst case' },
] as const;

export function ShockSimulator() {
  const [shock, setShock] = React.useState('Strait of Hormuz');
  const [severityPct, setSeverityPct] = React.useState(75);
  const severity = Math.round(severityPct) / 100;

  const { data: sit } = useSWR<SituationRoomResponse>('/intel/situation-room', fetcher, {
    refreshInterval: POLL.standard,
    revalidateOnFocus: false,
  });

  const { data: sim, isLoading } = useSWR<ShockSimResponse>(
    `/intel/shock-simulator?shock=${encodeURIComponent(shock)}&severity=${severity.toFixed(2)}`,
    fetcher,
    { keepPreviousData: true, revalidateOnFocus: false },
  );

  const posture = sit?.executive_digest?.threat_posture || 'CALM';
  const postureTone =
    posture === 'CRITICAL'
      ? 'border-negative/50 bg-negative/15 text-negative'
      : posture === 'ELEVATED'
        ? 'border-caution/50 bg-caution/15 text-caution'
        : posture === 'GUARDED'
          ? 'border-info/50 bg-info/15 text-info'
          : 'border-positive/40 bg-positive/10 text-positive';

  const receipt: ReceiptPayload | null = sim
    ? {
        kicker: '3-HOP SHOCK SIMULATOR',
        headline: `${sim.scenario_label} at ${Math.round(sim.severity * 100)}% severity`,
        subtitle: `Most hit: ${sim.most_exposed.slice(0, 3).map((n) => n.ticker).join(', ') || 'None'} · Top hedges: ${sim.natural_hedges.slice(0, 3).map((n) => n.ticker).join(', ') || 'None'}`,
        stats: [
          ...(sim.most_exposed.slice(0, 2).map((n) => ({
            label: `${n.ticker} (exposed)`,
            value: `${n.impact_score > 0 ? '+' : ''}${n.impact_score.toFixed(0)}`,
            tone: 'negative' as const,
          }))),
          ...(sim.natural_hedges.slice(0, 2).map((n) => ({
            label: `${n.ticker} (hedge)`,
            value: `+${n.impact_score.toFixed(0)}`,
            tone: 'positive' as const,
          }))),
        ],
        source: 'Sentinel /intel/shock-simulator',
      }
    : null;

  return (
    <div className="space-y-4">
      {/* Live Situation Room Header */}
      <section className="panel-hero p-4 sm:p-5 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <span className={`inline-flex items-center gap-1.5 rounded-md border px-2 py-0.5 font-mono text-micro font-semibold ${postureTone}`}>
              <ShieldAlert className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{posture === 'CALM' ? 'CALM' : posture}</span>
            </span>
            {sit?.macro_regime && (
              <span className="text-xs text-ink-dim font-mono">
                {cleanSlug(sit.macro_regime.regime)} · stress {sit.macro_regime.stress_score.toFixed(0)}/100
              </span>
            )}
          </div>
          {sit?.data_health && (
            <span className="text-micro font-mono tabular-nums text-ink-mute">
              {sit.data_health.sensor_coverage_pct.toFixed(0)}% of live feeds reporting
            </span>
          )}
        </div>

        <h2 className="font-serif text-2xl sm:text-3xl font-normal text-ink leading-tight">
          {sit?.executive_digest?.active_crisis_count
            ? `${sit.executive_digest.active_crisis_count} active shipping or geopolitical disruption${sit.executive_digest.active_crisis_count === 1 ? '' : 's'} right now`
            : 'No major disruptions active right now'}
        </h2>

        {sit?.executive_digest?.recommended_actions?.filter(
          (a) => !a.includes('No acute multi-domain'),
        ).length ? (
          <ul className="space-y-1 text-xs text-ink-dim">
            {sit.executive_digest.recommended_actions
              .filter((a) => !a.includes('No acute multi-domain'))
              .slice(0, 3)
              .map((act, i) => (
                <li key={i} className="flex items-start gap-2">
                  <ArrowRight className="h-3.5 w-3.5 text-accent shrink-0 mt-0.5" aria-hidden="true" />
                  <span>{act}</span>
                </li>
              ))}
          </ul>
        ) : (
          <p className="text-xs text-ink-dim">
            Pick a scenario below to see which stocks get hit first, which suppliers feel it next, and which stocks usually rise as a hedge.
          </p>
        )}

        {/* Debunked false alarms — builds real credibility */}
        {sit?.executive_digest?.false_alarm_debunks?.length ? (
          <div className="rounded-md border border-line bg-inset p-3 space-y-1">
            <div className="flex items-center gap-1.5 text-micro uppercase tracking-wider text-positive font-mono">
              <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
              <span>False alarms debunked by confounders</span>
            </div>
            {sit.executive_digest.false_alarm_debunks.map((d) => (
              <p key={d.playbook_id} className="text-xs text-ink-dim">
                <span className="font-medium text-ink">{d.title}:</span> {d.reason}
              </p>
            ))}
          </div>
        ) : null}
      </section>

      {/* Interactive 3-Hop Shock Simulator */}
      <section className="panel p-4 sm:p-5 space-y-4">
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div>
            <div className="flex items-center gap-1.5 text-micro uppercase tracking-wider text-caution font-mono">
              <Flame className="h-3.5 w-3.5" aria-hidden="true" />
              <span>What-if shock simulator</span>
            </div>
            <h3 className="mt-1 font-serif text-xl sm:text-2xl font-normal text-ink leading-tight">
              {sim?.scenario_label || shock}
            </h3>
            <p className="mt-0.5 text-xs text-ink-dim">
              Scores run from -100 (hardest hit) to +100 (biggest beneficiary) — relative exposure, not a price forecast.
            </p>
          </div>
          {receipt && <CopyReceiptButton receipt={receipt} />}
        </div>

        {/* Flashpoint selector buttons */}
        <div className="flex flex-wrap gap-1.5" role="group" aria-label="Shock scenarios">
          {FLASHPOINTS.map((fp) => {
            const active = shock === fp.key;
            return (
              <Button variant="ghost"
                key={fp.key}
                type="button"
                onClick={() => setShock(fp.key)}
                className={`cursor-pointer rounded-md border px-2.5 py-1.5 text-left transition-colors ${
                  active
                    ? 'border-line-accent bg-accent/15 text-ink'
                    : 'border-line bg-inset text-ink-dim hover:border-line-strong hover:text-ink'
                }`}
              >
                <div className="text-xs font-medium">{fp.label}</div>
                <div className="text-micro text-ink-mute">{fp.tag}</div>
              </Button>
            );
          })}
        </div>

        {/* Severity slider */}
        <div className="flex flex-wrap items-center gap-3 rounded-md border border-line bg-inset px-3 py-2.5">
          <div className="flex items-center gap-1.5 text-xs text-ink-dim shrink-0">
            <SlidersHorizontal className="h-3.5 w-3.5 text-accent" aria-hidden="true" />
            <span id="shock-severity-label">How bad</span>
          </div>
          <div role="group" aria-labelledby="shock-severity-label" className="flex flex-wrap gap-1.5">
            {SEVERITIES.map((s) => (
              <Button key={s.pct} size="sm" pressed={severityPct === s.pct} onClick={() => setSeverityPct(s.pct)}>
                {s.word}
              </Button>
            ))}
          </div>
          <span className="font-mono tabular-nums text-xs text-ink-mute">{severityPct}% of the worst case</span>
        </div>

        {/* 3-Hop Cascade Columns */}
        {isLoading && !sim ? (
          <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
            {[0, 1, 2].map((i) => (
              <div key={i} className="h-44 rounded-md border border-line bg-inset animate-pulse" />
            ))}
          </div>
        ) : sim ? (
          <>
            <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
              {sim.hops.map((hop) => (
                <div
                  key={hop.hop}
                  className="rounded-md border border-line bg-raised p-3 space-y-2.5"
                >
                  <div className="flex items-center justify-between border-b border-line pb-2">
                    <span className="font-mono text-xs font-semibold text-ink">
                      Hop {hop.hop} {hop.hop === 1 ? '· Direct' : hop.hop === 2 ? '· Supply Chain' : '· Macro & Hedges'}
                    </span>
                    <span className="rounded bg-inset px-1.5 py-0.5 font-mono text-micro text-ink-mute">
                      {hop.lag_window}
                    </span>
                  </div>
                  <div className="space-y-2">
                    {hop.nodes.map((node) => {
                      const pos = node.impact_score >= 0;
                      const pct = Math.min(100, Math.abs(node.impact_score));
                      return (
                        <div key={`${hop.hop}-${node.ticker}`} className="space-y-1">
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-mono text-xs font-semibold text-ink">
                              {isStockLike(node.ticker) ? (
                                <Link href={`/stock/${encodeURIComponent(node.ticker)}`} className="text-accent hover:underline">
                                  {node.ticker}
                                </Link>
                              ) : (
                                node.ticker
                              )}
                            </span>
                            <span
                              className={`font-mono tabular-nums text-xs font-semibold ${
                                pos ? 'text-positive' : 'text-negative'
                              }`}
                            >
                              {pos ? '+' : ''}
                              {node.impact_score.toFixed(0)} pts
                            </span>
                          </div>
                          <div className="h-1.5 w-full rounded-full bg-inset overflow-hidden">
                            <div
                              className={pos ? 'h-full bg-positive' : 'h-full bg-negative'}
                              style={{ width: `${pct}%` }}
                            />
                          </div>
                          <p className="text-micro text-ink-dim leading-snug">{node.mechanism}</p>
                        </div>
                      );
                    })}
                  </div>
                </div>
              ))}
            </div>

            {/* Summary Strip: Most Exposed vs Natural Hedges */}
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3 pt-1">
              <div className="rounded-md border border-negative/30 bg-negative/10 p-3 space-y-1.5">
                <div className="text-micro uppercase tracking-wider font-mono text-negative">
                  Most exposed
                </div>
                <div className="flex flex-wrap gap-2">
                  {sim.most_exposed.map((n) => (
                    <span
                      key={n.ticker}
                      className="inline-flex items-center gap-1 rounded border border-line bg-raised px-2 py-0.5 text-xs font-mono"
                    >
                      {isStockLike(n.ticker) ? (
                        <Link href={`/stock/${encodeURIComponent(n.ticker)}`} className="text-ink hover:text-accent hover:underline">
                          {n.ticker}
                        </Link>
                      ) : (
                        n.ticker
                      )}
                      <span className="tabular-nums text-negative">{n.impact_score.toFixed(0)} pts</span>
                    </span>
                  ))}
                </div>
              </div>
              <div className="rounded-md border border-positive/30 bg-positive/10 p-3 space-y-1.5">
                <div className="text-micro uppercase tracking-wider font-mono text-positive">
                  Beneficiaries &amp; hedges
                </div>
                <div className="flex flex-wrap gap-2">
                  {sim.natural_hedges.map((n) => (
                    <span
                      key={n.ticker}
                      className="inline-flex items-center gap-1 rounded border border-line bg-raised px-2 py-0.5 text-xs font-mono"
                    >
                      {isStockLike(n.ticker) ? (
                        <Link href={`/stock/${encodeURIComponent(n.ticker)}`} className="text-ink hover:text-accent hover:underline">
                          {n.ticker}
                        </Link>
                      ) : (
                        n.ticker
                      )}
                      <span className="tabular-nums text-positive">+{n.impact_score.toFixed(0)} pts</span>
                    </span>
                  ))}
                </div>
              </div>
            </div>
          </>
        ) : null}
      </section>
    </div>
  );
}

export default ShockSimulator;
