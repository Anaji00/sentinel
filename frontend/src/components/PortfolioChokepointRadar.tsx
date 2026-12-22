'use client';

/**
 * Portfolio Chokepoint X-Ray — wires GET /intel/portfolio-radar?tickers=...
 *
 * Lets any investor enter 2–15 tickers (or click a popular basket preset) to see
 * hidden shared geopolitical/supply-chain chokepoints, veto-exposed weight %,
 * natural hedges, and cross-domain opportunity buckets.
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { AlertTriangle, ShieldCheck, Radar, ArrowRight } from 'lucide-react';
import { fetcher } from '../lib/api';
import { POLL } from './ui/DataProvider';
import { Button } from './ui/Button';
import { Input } from './ui/Input';

interface VetoedHolding {
  ticker: string;
  weight_pct: number;
  veto_gates: string[];
}

interface CrisisConcentration {
  playbook_id: string;
  title: string;
  exposed_tickers: string[];
  exposed_weight_pct: number;
  offsetting_hedge_weight_pct: number;
  net_unhedged_pct: number;
}

interface NaturalHedge {
  playbook_id: string;
  beneficiary_tickers: string[];
  hedge_weight_pct: number;
}

interface BucketEntry {
  ticker: string;
  conviction_score: number;
  veto_gates: string[];
  smart_money_regime: string;
  battleground_intensity: number;
  top_pattern?: string | null;
}

interface PortfolioRadarResponse {
  holdings_count: number;
  veto_exposed_weight_pct: number;
  vetoed_holdings?: VetoedHolding[];
  hidden_crisis_concentrations: CrisisConcentration[];
  natural_hedges: NaturalHedge[];
  risk_alerts: string[];
  macro_regime: string;
  opportunity_buckets?: {
    scanned_count: number;
    asymmetric_longs: BucketEntry[];
    fragile_shorts_or_avoids: BucketEntry[];
    high_vol_battlegrounds: BucketEntry[];
  };
}

const PRESETS: { id: string; label: string; tickers: string }[] = [
  { id: 'mag7', label: 'Mag 7', tickers: 'AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA' },
  { id: 'chips', label: 'AI Chips', tickers: 'NVDA,TSM,AMD,AVGO,ASML,MU,INTC' },
  { id: 'defense', label: 'Surveillance & Defense', tickers: 'PLTR,AXON,LMT,RTX,LDOS,BAH' },
  { id: 'energy', label: 'Energy & Shipping', tickers: 'XOM,CVX,FRO,ZIM,DAL,LNG' },
];

function cleanSlug(s: string): string {
  return s.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase());
}

export function PortfolioChokepointRadar({
  initialTickers = 'NVDA,TSM,AAPL,AMD,XOM,LMT',
  compact = false,
}: {
  initialTickers?: string;
  compact?: boolean;
}) {
  const [draft, setDraft] = React.useState(initialTickers);
  const [activeTickers, setActiveTickers] = React.useState(initialTickers);

  // `initialTickers` names the state's first value, and React reads it once. Every caller that recomputes it -- the hub passes the
  // portfolio the page is scoped to -- was handing this component a new list that it silently ignored, so the radar kept scanning whichever
  // set happened to be mounted first. Keyed on the prop, so a scan the operator started by hand survives re-renders that do not change it.
  React.useEffect(() => {
    setDraft(initialTickers);
    setActiveTickers(initialTickers);
  }, [initialTickers]);

  const normalized = React.useMemo(
    () =>
      activeTickers
        .split(/[\s,;]+/)
        .map((t) => t.trim().toUpperCase().replace(/[^A-Z0-9.=^-]/g, ''))
        .filter(Boolean)
        .slice(0, 15)
        .join(','),
    [activeTickers],
  );

  const { data, isLoading, error } = useSWR<PortfolioRadarResponse>(
    normalized ? `/intel/portfolio-radar?tickers=${encodeURIComponent(normalized)}` : null,
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  const runScan = (e?: React.FormEvent) => {
    if (e) e.preventDefault();
    const cleaned = draft
      .split(/[\s,;]+/)
      .map((t) => t.trim().toUpperCase().replace(/[^A-Z0-9.=^-]/g, ''))
      .filter(Boolean)
      .slice(0, 15)
      .join(',');
    if (cleaned) {
      setDraft(cleaned);
      setActiveTickers(cleaned);
    }
  };

  const applyPreset = (tickers: string) => {
    setDraft(tickers);
    setActiveTickers(tickers);
  };

  return (
    <section className="panel p-4 sm:p-5 space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <div className="flex items-center gap-1.5 text-micro uppercase tracking-wider text-accent font-mono">
            <Radar className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Portfolio risk check</span>
          </div>
          <h2 className="mt-1 font-serif text-xl sm:text-2xl font-normal text-ink leading-tight">
            Check your stocks for shared risks
          </h2>
          {!compact && (
            <p className="mt-1 text-xs text-ink-dim max-w-2xl">
              Enter your tickers or pick a basket to see if multiple holdings depend on the same shipping lane, factory, or risk flag.
            </p>
          )}
        </div>
      </div>

      {/* Preset chips + ticker input */}
      <div className="space-y-2">
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="text-micro uppercase tracking-wider text-ink-mute mr-1">Baskets</span>
          {PRESETS.map((p) => {
            const active = normalized === p.tickers;
            return (
              <Button variant="ghost"
                key={p.id}
                type="button"
                onClick={() => applyPreset(p.tickers)}
                className={`cursor-pointer rounded-md border px-2 py-0.5 text-micro font-medium transition-colors ${
                  active
                    ? 'border-line-accent bg-accent/15 text-accent'
                    : 'border-line bg-inset text-ink-dim hover:border-line-strong hover:text-ink'
                }`}
              >
                {p.label}
              </Button>
            );
          })}
        </div>

        <form onSubmit={runScan} className="flex flex-wrap items-center gap-2">
          <Input
            label="Comma-separated portfolio tickers"
            hideLabel
            size="sm"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            placeholder="NVDA, TSM, AAPL, XOM, LMT"
            containerClassName="flex-1 min-w-[200px]"
            className="font-mono uppercase"
          />
          <Button variant="ghost"
            type="submit"
            className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-line-accent bg-accent/15 px-3 py-1.5 text-xs font-medium text-accent hover:bg-accent/25"
          >
            <span>Scan basket</span>
            <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
          </Button>
        </form>
      </div>

      {/* Body */}
      {isLoading && !data ? (
        <div className="grid grid-cols-2 sm:grid-cols-4 gap-2">
          {[0, 1, 2, 3].map((i) => (
            <div key={i} className="h-16 rounded-md bg-inset border border-line animate-pulse" />
          ))}
        </div>
      ) : error ? (
        <div className="rounded-md border border-line bg-inset px-3 py-2 text-xs text-ink-dim">
          Could not scan that basket right now. Check ticker symbols or retry in a moment.
        </div>
      ) : data ? (
        <div className="space-y-3">
          {/* One sentence instead of four number tiles. */}
          <p className="text-sm text-ink-dim">
            <span
              className={`font-mono ${
                data.veto_exposed_weight_pct >= 15
                  ? 'text-negative'
                  : data.veto_exposed_weight_pct > 0
                    ? 'text-caution'
                    : 'text-positive'
              }`}
            >
              {data.veto_exposed_weight_pct.toFixed(1)}%
            </span>{' '}
            of this list sits in names the risk checks flag.{' '}
            {data.hidden_crisis_concentrations.length > 0 ? (
              <span className="text-caution">
                {data.hidden_crisis_concentrations.length}{' '}
                {data.hidden_crisis_concentrations.length === 1 ? 'risk is' : 'risks are'} shared by more than one stock
              </span>
            ) : (
              'No risk is shared by more than one stock'
            )}
            {data.natural_hedges.length > 0
              ? `, and ${data.natural_hedges.length} ${data.natural_hedges.length === 1 ? 'pair offsets' : 'pairs offset'} each other.`
              : '.'}{' '}
            <span className="text-ink-mute">Market mood: {cleanSlug(data.macro_regime || 'normal')}.</span>
          </p>

          {/* Risk alerts */}
          {data.risk_alerts.length > 0 && (
            <div className="space-y-1.5">
              {data.risk_alerts.map((alert, i) => (
                <div
                  key={i}
                  className="flex items-start gap-2 rounded-md border border-caution/40 bg-caution/10 px-3 py-2 text-xs text-ink"
                >
                  <AlertTriangle className="h-3.5 w-3.5 text-caution shrink-0 mt-0.5" aria-hidden="true" />
                  <span>{alert}</span>
                </div>
              ))}
            </div>
          )}

          {/* Hidden crisis concentrations */}
          {data.hidden_crisis_concentrations.length > 0 ? (
            <div className="space-y-2">
              <div className="text-micro uppercase tracking-wider text-ink-mute">
                Shared chokepoint exposure
              </div>
              <div className="grid grid-cols-1 md:grid-cols-2 gap-2">
                {data.hidden_crisis_concentrations.map((c) => (
                  <div
                    key={c.playbook_id}
                    className="rounded-md border border-line bg-raised p-3 space-y-2"
                  >
                    <div className="flex items-start justify-between gap-2">
                      <span className="text-xs font-medium text-ink">{c.title}</span>
                      <span className="font-mono tabular-nums text-xs font-semibold text-negative shrink-0">
                        {c.net_unhedged_pct.toFixed(0)}% net
                      </span>
                    </div>
                    <div className="h-1.5 w-full rounded-full bg-inset overflow-hidden">
                      <div
                        className="h-full bg-negative"
                        style={{ width: `${Math.min(100, c.net_unhedged_pct)}%` }}
                      />
                    </div>
                    <div className="flex flex-wrap items-center justify-between gap-2 text-micro text-ink-dim">
                      <div className="flex flex-wrap items-center gap-1">
                        <span>Exposed:</span>
                        {c.exposed_tickers.map((t) => (
                          <Link key={t} href={`/stock/${encodeURIComponent(t)}`} className="font-mono text-accent hover:underline">
                            {t}
                          </Link>
                        ))}
                      </div>
                      <span className="font-mono tabular-nums text-ink-mute">
                        {c.offsetting_hedge_weight_pct > 0
                          ? `Offset ${c.offsetting_hedge_weight_pct.toFixed(0)}%`
                          : 'Unhedged'}
                      </span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          ) : (
            <div className="flex items-center gap-2 rounded-md border border-line bg-inset px-3 py-2 text-xs text-ink-dim">
              <ShieldCheck className="h-4 w-4 text-positive shrink-0" aria-hidden="true" />
              <span>
                No active multi-domain crisis chokepoint overlaps these {data.holdings_count} names right now.
              </span>
            </div>
          )}

          {/* Natural hedges & opportunity buckets */}
          {!compact && (data.natural_hedges.length > 0 || data.opportunity_buckets) && (
            <div className="grid grid-cols-1 md:grid-cols-3 gap-2 pt-1">
              <div className="rounded-md border border-line bg-inset p-3 space-y-1.5">
                <div className="text-micro uppercase tracking-wider text-positive">
                  Stronger setups ({data.opportunity_buckets?.asymmetric_longs.length ?? 0})
                </div>
                {data.opportunity_buckets?.asymmetric_longs.length ? (
                  <div className="flex flex-wrap gap-1.5">
                    {data.opportunity_buckets.asymmetric_longs.slice(0, 5).map((e) => (
                      <Link
                        key={e.ticker}
                        href={`/stock/${encodeURIComponent(e.ticker)}`}
                        className="inline-flex items-center gap-1 rounded border border-line bg-raised px-1.5 py-0.5 text-micro font-mono hover:border-line-accent"
                      >
                        <span className="text-ink">{e.ticker}</span>
                        <span className="tabular-nums text-positive">
                          {e.conviction_score.toFixed(0)}
                        </span>
                      </Link>
                    ))}
                  </div>
                ) : (
                  <p className="text-micro text-ink-mute">None stand out right now.</p>
                )}
              </div>

              <div className="rounded-md border border-line bg-inset p-3 space-y-1.5">
                <div className="text-micro uppercase tracking-wider text-caution">
                  Heavy disagreement ({data.opportunity_buckets?.high_vol_battlegrounds.length ?? 0})
                </div>
                {data.opportunity_buckets?.high_vol_battlegrounds.length ? (
                  <div className="flex flex-wrap gap-1.5">
                    {data.opportunity_buckets.high_vol_battlegrounds.slice(0, 5).map((e) => (
                      <Link
                        key={e.ticker}
                        href={`/stock/${encodeURIComponent(e.ticker)}`}
                        className="inline-flex items-center gap-1 rounded border border-line bg-raised px-1.5 py-0.5 text-micro font-mono hover:border-line-accent"
                      >
                        <span className="text-ink">{e.ticker}</span>
                        <span className="tabular-nums text-caution">
                          {e.battleground_intensity.toFixed(0)}
                        </span>
                      </Link>
                    ))}
                  </div>
                ) : (
                  <p className="text-micro text-ink-mute">No sharp buyer-vs-seller fights right now.</p>
                )}
              </div>

              <div className="rounded-md border border-line bg-inset p-3 space-y-1.5">
                <div className="text-micro uppercase tracking-wider text-negative">
                  Risk-flagged ({data.opportunity_buckets?.fragile_shorts_or_avoids.length ?? 0})
                </div>
                {data.opportunity_buckets?.fragile_shorts_or_avoids.length ? (
                  <div className="flex flex-wrap gap-1.5">
                    {data.opportunity_buckets.fragile_shorts_or_avoids.slice(0, 5).map((e) => (
                      <Link
                        key={e.ticker}
                        href={`/stock/${encodeURIComponent(e.ticker)}`}
                        className="inline-flex items-center gap-1 rounded border border-line bg-raised px-1.5 py-0.5 text-micro font-mono hover:border-line-accent"
                      >
                        <span className="text-ink">{e.ticker}</span>
                        <span className="tabular-nums text-negative">
                          {e.veto_gates.length ? `${e.veto_gates.length} flag` : e.conviction_score.toFixed(0)}
                        </span>
                      </Link>
                    ))}
                  </div>
                ) : (
                  <p className="text-micro text-ink-mute">No holdings triggered risk flags.</p>
                )}
              </div>
            </div>
          )}
        </div>
      ) : null}
    </section>
  );
}

export default PortfolioChokepointRadar;
