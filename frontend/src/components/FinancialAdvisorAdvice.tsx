'use client';

import React, { useState, useMemo } from 'react';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';
import { fetcher } from '../lib/api';
import { Card } from './ui/Card';
import { Badge } from './ui/Badge';
import ExplainabilityModal from './ExplainabilityModal';
import { ProvenanceBadge } from './ProvenanceBadge';
import { ProvenanceValue } from './ProvenanceValue';
import { ABSENT, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import { IconCheck, IconClose, IconSignal, IconTarget } from '@/components/ui/icons';
import { useDialog } from './ui/useDialog';
import { POLL } from './ui/DataProvider';

interface TechnicalIndicators {
  rsi?: number;
  ema_12?: number;
  ema_26?: number;
  atr?: number;
  current_price?: number;
  dist_sma_20_pct?: number;
  dist_sma_50_pct?: number;
  dist_sma_200_pct?: number;
  ma_alignment?: string;
}

interface FibLevels {
  [key: string]: number;
}

interface GarchVolatilityCone {
  cond_volatility_pct?: number;
  tp1_sigma_1_0?: number;
  tp2_sigma_2_0?: number;
  tp3_sigma_3_0?: number;
  sl_sigma_1_5?: number;
}

interface SmartMoneyConvergence {
  is_aligned?: boolean;
  insider_buyer_role?: string;
  insider_notional_usd?: number;
  option_sweep_premium_usd?: number;
}

interface TradingSignal {
  ticker: string;
  action: 'BUY' | 'SELL' | 'HOLD';
  /** 'proven' only when the trigger's family passed the reaction study. */
  evidence_status?: 'proven' | 'unproven';
  trade_type?: string;
  entry_level: number;
  target_price: number;
  stop_loss: number;
  risk_reward_ratio: number;
  kelly_allocation_pct: number;
  conviction_score: number;
  sigma_shock?: number;
  expected_move_usd?: number;
  expected_move_pct?: number;
  order_type?: string;
  slippage_est_bps?: number;
  microstructure_stop_multiplier?: number;
  volatility_cone?: GarchVolatilityCone;
  smart_money?: SmartMoneyConvergence;
  technical_indicators?: TechnicalIndicators;
  fib_levels?: FibLevels;
  quantitative_rationale: string;
}

interface BlackLittermanAllocation {
  ticker: string;
  target_weight_pct: number;
  expected_return_pct?: number;
  equilibrium_weight_pct?: number;
}

interface PortfolioMetrics {
  var_95_pct?: number;
  cvar_99_pct?: number;
  sharpe_ratio?: number;
  recommended_cash_pct?: number;
  max_drawdown_est?: number;
  hawkes_risk_factor?: number;
  metrics_source?: string;
  risk_horizon?: string;
  annualization_basis?: string;
  /** The ticker whose price series these figures describe -- not a portfolio. */
  subject_ticker?: string;
}

interface AdviceBrief {
  market_regime?: string;
  portfolio_metrics?: PortfolioMetrics;
  black_litterman_allocations?: BlackLittermanAllocation[];
  highest_conviction_plays?: TradingSignal[];
  general_hedging_strategy?: string;
}

interface AdviceResponse {
  agent?: string;
  brief?: AdviceBrief;
}

export default function FinancialAdvisorAdvice() {
  const [selectedPlay, setSelectedPlay] = useState<TradingSignal | null>(null);

  // Escape, focus trap, focus restore, backdrop dismiss. This overlay had
  // none of them: a keyboard user could tab out of it into the page behind,
  // which is still focusable and now invisible under the backdrop.
  const dialog = useDialog(Boolean(selectedPlay), () => setSelectedPlay(null), 'Play detail');
  const [explainingSignal, setExplainingSignal] = useState<string | null>(null);
  const [toastMessage, setToastMessage] = useState<string | null>(null);
  // Kelly sizes against the book, not against a literal.
  //
  // This was `useState(100000)` and nothing ever read the real account, so a
  // 2% Kelly position was 2% of a number typed into the source -- which had
  // been harmless only because the paper book never held anything: a fill
  // landed in a broker discarded with the request, so the balance never moved
  // from 100,000 anyway. Now that a position persists and cash moves, sizing
  // off a stale figure is sizing off the wrong book.
  //
  // The override stays: an operator sizing for capital held elsewhere is a
  // real thing to want. It just is not the default any more.
  const [capitalOverride, setCapitalOverride] = useState<number | null>(null);
  const [filterCategory, setFilterCategory] = useState<'ALL' | 'BUY' | 'SELL' | 'SMART_MONEY'>(
    'ALL',
  );

  React.useEffect(() => {
    if (toastMessage) {
      const t = setTimeout(() => setToastMessage(null), 4500);
      return () => clearTimeout(t);
    }
  }, [toastMessage]);

  const { data, isLoading, error: adviceError, mutate: retryAdvice } = useSWR<AdviceResponse>('/financial/advice', fetcher, {
    refreshInterval: POLL.slow,
  });

  const { data: account } = useSWR<{ portfolio_value: number; buying_power: number }>(
    '/portfolio/account',
    fetcher,
    { refreshInterval: POLL.standard },
  );

  // The override, then the real book, then the historical default -- which is
  // reached only while the account request is still in flight.
  const portfolioCapital = capitalOverride ?? account?.portfolio_value ?? 100000;
  const capitalIsFromBook = capitalOverride === null && account?.portfolio_value !== undefined;

  const brief = data?.brief;
  const plays = useMemo(() => brief?.highest_conviction_plays || [], [brief]);
  const metrics = brief?.portfolio_metrics;
  const blAllocations = brief?.black_litterman_allocations || [];

  const filteredPlays = useMemo(() => {
    return plays.filter((p) => {
      if (filterCategory === 'BUY') return p.action === 'BUY';
      if (filterCategory === 'SELL') return p.action === 'SELL';
      if (filterCategory === 'SMART_MONEY')
        return p.smart_money?.is_aligned || p.conviction_score >= 0.85;
      return true;
    });
  }, [plays, filterCategory]);

  const orderInFlight = React.useRef(false);

  const handleExecuteOrder = async (signal: TradingSignal) => {
    const positionUsd = Number((portfolioCapital * (signal.kelly_allocation_pct / 100)).toFixed(2));

    // An entry price of zero is not a degraded signal, it is an instruction that
    // cannot be followed -- and the endpoint divides the position size by
    // max(0.01, entry_price), so a zero would submit an order for a hundred
    // times the intended dollar value. Refuse before it reaches the wire.
    if (!Number.isFinite(signal.entry_level) || signal.entry_level <= 0) {
      setToastMessage(
        `REFUSED: ${signal.ticker} carries no entry price ($${signal.entry_level}). Nothing was sent.`,
      );
      setSelectedPlay(null);
      return;
    }

    // A second click while the first request is out would place the same order twice.
    if (orderInFlight.current) return;
    orderInFlight.current = true;
    try {
      const res = await fetch('/api/proxy/api/v1/trading/orders/execute', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          ticker: signal.ticker,
          action: signal.action,
          order_type: signal.order_type || 'Limit',
          entry_price: signal.entry_level,
          target_price: signal.target_price,
          stop_loss: signal.stop_loss,
          position_size_usd: positionUsd,
          kelly_allocation_pct: signal.kelly_allocation_pct,
          conviction_score: signal.conviction_score,
          trade_type: signal.trade_type || 'Quantitative Breakout',
        }),
      });

      // fetch() rejects only on a network failure, so a 400, 403 or 500 arrives
      // here as a resolved response. Without this check the rejection fell into
      // the success branch, data.order_id was undefined, and the `||` below
      // minted a random string that was shown to the operator as confirmation
      // of an order the broker had refused.
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        const detail = (typeof data?.detail === 'string' && data.detail) || `HTTP ${res.status}`;
        setToastMessage(`REJECTED: ${signal.action} ${signal.ticker} — ${detail}`);
        setSelectedPlay(null);
        return;
      }

      // Only a response that actually carries an order id is a placed order.
      if (!data.order_id) {
        setToastMessage(
          `UNCONFIRMED: ${signal.action} ${signal.ticker} — the broker returned no order id. Check the account before retrying.`,
        );
        setSelectedPlay(null);
        return;
      }

      setToastMessage(
        `EXECUTED [${data.order_id}]: ${signal.action} ${signal.ticker} @ $${signal.entry_level} | Sized ${formatCurrency(positionUsd, { decimals: 0 })} (${signal.kelly_allocation_pct}% Kelly) via ${data.broker || 'broker'}`,
      );
    } catch {
      // A genuine network failure. The request did not arrive, so nothing was
      // placed -- the old copy here read "SIMULATED DISPATCH ... via Alpaca
      // Paper Bridge", which a reader takes for a successful paper trade.
      setToastMessage(
        `NOT SENT: ${signal.action} ${signal.ticker} — could not reach the trading API. No order was placed.`,
      );
    } finally {
      orderInFlight.current = false;
    }
    setSelectedPlay(null);
  };

  const modalCalculations = useMemo(() => {
    if (!selectedPlay) return null;
    const kellyPct = selectedPlay.kelly_allocation_pct ?? 5.0;
    const posSizeUsd = portfolioCapital * (kellyPct / 100.0);
    const shares = selectedPlay.entry_level > 0 ? posSizeUsd / selectedPlay.entry_level : 0;
    const riskPerShare = Math.abs(selectedPlay.entry_level - selectedPlay.stop_loss);
    const maxRiskUsd = shares * riskPerShare;
    const rewardPerShare = Math.abs(selectedPlay.target_price - selectedPlay.entry_level);
    const maxProfitUsd = shares * rewardPerShare;

    return {
      posSizeUsd: posSizeUsd.toFixed(2),
      shares: shares.toFixed(2),
      maxRiskUsd: maxRiskUsd.toFixed(2),
      maxProfitUsd: maxProfitUsd.toFixed(2),
    };
  }, [selectedPlay, portfolioCapital]);

  return (
    <Card
      title="Portfolio"
      badge={
        <Badge variant={brief?.market_regime?.includes('RISK_ON') ? 'success' : 'warning'}>
          REGIME: {brief?.market_regime ? brief.market_regime.toUpperCase() : 'EVALUATING...'}
        </Badge>
      }
      noPadding
    >
      {/* Execution Toast Notification */}
      {toastMessage && (
        <div className="absolute top-12 left-3 right-3 z-30 bg-positive/10 border border-positive/30 p-3 rounded-md text-positive text-xs shadow-panel flex items-center justify-between animate-pulse">
          <div className="flex items-center gap-2">
            <span className="text-positive font-bold text-sm">
              <IconCheck className="inline-block shrink-0" />
            </span>
            <span>{toastMessage}</span>
          </div>
          <button
            onClick={() => setToastMessage(null)}
            aria-label="Dismiss"
            className="text-positive font-bold text-sm ml-2 hover:text-ink"
          >
            <IconClose />
          </button>
        </div>
      )}

      <div className="p-3.5 space-y-3 flex-1 overflow-y-auto text-xs">
        {/* Portfolio Risk Telemetry HUD */}
        <div className="grid grid-cols-4 gap-2 py-2.5 border-t border-line text-micro">
          <div className="py-1.5 border-t border-line space-y-1">
            <div className="flex items-center justify-between">
              <span
                className="text-ink-mute block text-micro"
                title={metrics?.annualization_basis || undefined}
              >
                {metrics?.subject_ticker ? `${metrics.subject_ticker} VaR` : 'VaR'} (95%, {metrics?.risk_horizon || '—'})
              </span>
              <ProvenanceBadge
                sourceType={
                  metrics?.metrics_source === 'computed' && metrics?.var_95_pct !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder'
                }
              />
            </div>
            <ProvenanceValue
              value={metrics?.var_95_pct}
              provenance={{
                source_type:
                  metrics?.metrics_source === 'computed' && metrics?.var_95_pct !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder',
              }}
              showBadge={false}
              format="percent"
              className="text-accent font-bold"
            />
          </div>
          <div className="py-1.5 border-t border-line space-y-1">
            <div className="flex items-center justify-between">
              <span className="text-ink-mute block text-micro">
                {metrics?.subject_ticker ? `${metrics.subject_ticker} SHARPE` : 'SHARPE RATIO'}
              </span>
              <ProvenanceBadge
                sourceType={
                  metrics?.metrics_source === 'computed' && metrics?.sharpe_ratio !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder'
                }
              />
            </div>
            <ProvenanceValue
              value={metrics?.sharpe_ratio}
              provenance={{
                source_type:
                  metrics?.metrics_source === 'computed' && metrics?.sharpe_ratio !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder',
              }}
              showBadge={false}
              format="number"
              className="text-positive font-bold"
            />
          </div>
          <div className="py-1.5 border-t border-line space-y-1">
            <div className="flex items-center justify-between">
              <span className="text-ink-mute block text-micro">Cash buffer</span>
              <ProvenanceBadge
                sourceType={
                  metrics?.recommended_cash_pct !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder'
                }
              />
            </div>
            <ProvenanceValue
              value={metrics?.recommended_cash_pct}
              provenance={{
                source_type:
                  metrics?.recommended_cash_pct !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder',
              }}
              showBadge={false}
              format="percent"
              className="text-caution font-bold"
            />
          </div>
          <div className="py-1.5 border-t border-line space-y-1">
            <div className="flex items-center justify-between">
              <span className="text-ink-mute block text-micro">Hawkes factor</span>
              <ProvenanceBadge
                sourceType={
                  metrics?.hawkes_risk_factor !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder'
                }
              />
            </div>
            <ProvenanceValue
              value={metrics?.hawkes_risk_factor}
              provenance={{
                source_type:
                  metrics?.hawkes_risk_factor !== undefined
                    ? 'computed_deterministic'
                    : 'disclosed_placeholder',
              }}
              showBadge={false}
              format="number"
              className="text-accent font-bold"
            />
          </div>
        </div>

        {/* Black-Litterman Portfolio Target Weight Bar */}
        <div className="py-2.5 border-t border-line space-y-1.5 text-micro">
          <div className="flex items-center justify-between text-ink-dim">
            <span className="font-semibold text-ink text-xs">Black-Litterman target weights</span>
            <span className="text-accent font-bold">Suggested allocation</span>
          </div>
          <div className="flex h-3.5 w-full rounded-md overflow-hidden bg-raised border border-line">
            {blAllocations.map((a, i) => (
              <div
                key={i}
                style={{ width: `${a.target_weight_pct}%` }}
                className={`h-full border-r border-line transition-all ${
                  i === 0
                    ? 'bg-accent'
                    : i === 1
                      ? 'bg-info'
                      : i === 2
                        ? 'bg-positive'
                        : 'bg-caution'
                }`}
                title={`${a.ticker}: ${a.target_weight_pct}% Target Weight`}
              />
            ))}
          </div>
          <div className="flex items-center justify-between text-micro text-ink-dim pt-0.5">
            {blAllocations.map((a, i) => (
              <div key={i} className="flex items-center gap-1">
                <span
                  className={`h-1.5 w-1.5 rounded-full ${
                    i === 0
                      ? 'bg-accent'
                      : i === 1
                        ? 'bg-info'
                        : i === 2
                          ? 'bg-positive'
                          : 'bg-caution'
                  }`}
                />
                <span>
                  {a.ticker}: <strong className="text-ink">{a.target_weight_pct}%</strong>
                </span>
              </div>
            ))}
          </div>
        </div>

        {/* Hedging Strategy Briefing */}
        <div className="py-2.5 border-t border-line text-xs space-y-1">
          <div className="flex items-center justify-between text-accent font-bold text-micro">
            <span className="flex items-center gap-1.5">
              <span className="h-1.5 w-1.5 rounded-full bg-accent animate-ping" />
              Risk mandate
            </span>
            <span className="text-positive text-micro">Sized at quarter-Kelly</span>
          </div>
          <p className="text-micro text-ink-dim font-sans leading-relaxed">
            {brief?.general_hedging_strategy ||
              'Maintain cash liquidity buffer while accumulating high-conviction breakout trades on quarter-Kelly position sizing.'}
          </p>
        </div>

        {/* Filter Category Tabs */}
        <div className="flex items-center justify-between gap-1 border-b border-line pb-2 pt-1 text-micro">
          <span className="text-ink-dim font-bold text-micro">
            CONVICTION SIGNALS ({filteredPlays.length})
          </span>
          <div className="flex items-center gap-1">
            {(
              [
                { id: 'ALL', label: 'ALL' },
                { id: 'BUY', label: 'Buy' },
                { id: 'SELL', label: 'Sell or hedge' },
                { id: 'SMART_MONEY', label: 'Smart money' },
              ] as const
            ).map((tab) => (
              <button
                key={tab.id}
                onClick={() => setFilterCategory(tab.id)}
                className={`px-2 py-0.5 rounded transition-colors cursor-pointer font-bold ${
                  filterCategory === tab.id
                    ? 'bg-accent-dim text-accent border border-line-accent'
                    : 'bg-raised text-ink-dim hover:bg-overlay'
                }`}
              >
                {tab.label}
              </button>
            ))}
          </div>
        </div>

        {/* Conviction Plays Stream */}
        <div className="space-y-2.5">
          {isLoading ? (
            <div className="text-center py-8 text-ink-mute animate-pulse">
              Computing multi-factor quant signals...
            </div>
          ) : failedWithout(adviceError, data) ? (
            <PanelError what="trade signals" onRetry={() => void retryAdvice()} />
          ) : filteredPlays.length === 0 ? (
            <div className="text-center py-6 text-ink-mute">
              No active signals matching filter criteria.
            </div>
          ) : (
            filteredPlays.map((p, idx) => (
              <div
                key={idx}
                onClick={() => setSelectedPlay(p)}
                className="p-3 rounded-md bg-page border border-line hover:border-line-accent hover:bg-raised/80 cursor-pointer transition-all space-y-2 group shadow-md"
              >
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-2">
                    <span className="text-sm font-bold text-ink group-hover:text-accent transition-colors">
                      {p.ticker}
                    </span>
                    <span
                      className={`px-2 py-0.5 rounded text-micro font-bold ${
                        p.action === 'BUY'
                          ? 'bg-positive/10 text-positive border border-positive/30'
                          : 'bg-negative/10 text-negative border border-negative/30'
                      }`}
                    >
                      {p.trade_type || p.action}
                    </span>
                    <span
                      title={
                        p.evidence_status === 'proven'
                          ? 'The trigger family passed the reaction study'
                          : 'No trigger family has passed the reaction study; size is capped'
                      }
                      className={`px-1.5 py-0.5 rounded text-micro font-bold border ${
                        p.evidence_status === 'proven'
                          ? 'border-positive/30 text-positive'
                          : 'border-line text-ink-mute'
                      }`}
                    >
                      {p.evidence_status === 'proven' ? 'PROVEN' : 'UNPROVEN'}
                    </span>
                    {p.smart_money?.is_aligned && (
                      <span className="px-1.5 py-0.5 rounded text-micro font-extrabold bg-accent-dim text-accent border border-line-accent">
                        Institutional agreement
                      </span>
                    )}
                    {typeof p.microstructure_stop_multiplier === 'number' &&
                      p.microstructure_stop_multiplier < 1.0 && (
                        <span className="px-1.5 py-0.5 rounded text-micro font-extrabold bg-caution/10 text-caution border border-caution/30 animate-pulse">
                          OFI STOP TIGHTENED ({p.microstructure_stop_multiplier}x ATR)
                        </span>
                      )}
                  </div>

                  <div className="flex items-center gap-2">
                    <span className="text-micro text-ink-dim">
                      CONVICTION:{' '}
                      <span className="text-positive font-bold">
                        {formatPercent(p.conviction_score, { from: 'ratio', decimals: 0 })}
                      </span>
                    </span>
                    <span className="px-2 py-0.5 rounded text-micro font-bold bg-accent-dim text-accent border border-line">
                      KELLY {p.kelly_allocation_pct}%
                    </span>
                  </div>
                </div>

                {/* Price & Moving Average Distances Breakdown */}
                <div className="grid grid-cols-4 gap-1 text-micro py-2 border-t border-line">
                  <div>
                    <span className="text-ink-mute block">Entry / target</span>
                    <span className="text-ink font-bold">
                      ${p.entry_level}{' '} ${p.target_price}
                    </span>
                  </div>
                  <div>
                    <span className="text-ink-mute block">SMA 20 dist</span>
                    <span
                      className={`font-bold ${
                        p.technical_indicators?.dist_sma_20_pct == null
                          ? 'text-ink-mute'
                          : p.technical_indicators.dist_sma_20_pct >= 0
                            ? 'text-positive'
                            : 'text-negative'
                      }`}
                    >
                      {p.technical_indicators?.dist_sma_20_pct != null
                        ? `${p.technical_indicators.dist_sma_20_pct > 0 ? '+' : ''}${p.technical_indicators.dist_sma_20_pct}%`
                        : '—'}
                    </span>
                  </div>
                  <div>
                    <span className="text-ink-mute block">SMA 50 dist</span>
                    <span
                      className={`font-bold ${
                        p.technical_indicators?.dist_sma_50_pct == null
                          ? 'text-ink-mute'
                          : p.technical_indicators.dist_sma_50_pct >= 0
                            ? 'text-positive'
                            : 'text-negative'
                      }`}
                    >
                      {p.technical_indicators?.dist_sma_50_pct != null
                        ? `${p.technical_indicators.dist_sma_50_pct > 0 ? '+' : ''}${p.technical_indicators.dist_sma_50_pct}%`
                        : '—'}
                    </span>
                  </div>
                  <div>
                    <span className="text-ink-mute block">SMA 200 dist</span>
                    <span
                      className={`font-bold ${
                        p.technical_indicators?.dist_sma_200_pct == null
                          ? 'text-ink-mute'
                          : p.technical_indicators.dist_sma_200_pct >= 0
                            ? 'text-positive'
                            : 'text-negative'
                      }`}
                    >
                      {p.technical_indicators?.dist_sma_200_pct != null
                        ? `${p.technical_indicators.dist_sma_200_pct > 0 ? '+' : ''}${p.technical_indicators.dist_sma_200_pct}%`
                        : '—'}
                    </span>
                  </div>
                </div>

                <p className="text-micro text-ink-dim font-sans leading-snug line-clamp-2">
                  {p.quantitative_rationale}
                </p>
              </div>
            ))
          )}
        </div>
      </div>

      {/* Trade Signal Execution Inspector Modal */}
      {selectedPlay && (
        <div
          className="fixed inset-0 z-50 bg-black/85 flex items-center justify-center p-4"
          {...dialog.overlayProps}
        >
          <div
            className="bg-raised border border-line-accent rounded-md max-w-xl w-full p-6 space-y-4 text-xs max-h-[90vh] overflow-y-auto"
            {...dialog.panelProps}
          >
            {/* Modal Header */}
            <div className="flex items-center justify-between border-b border-line pb-3">
              <div className="flex items-center gap-2">
                <span className="text-base font-extrabold text-ink">{selectedPlay.ticker}</span>
                <span
                  className={`px-2.5 py-0.5 rounded-md text-xs font-extrabold ${
                    selectedPlay.action === 'BUY'
                      ? 'bg-positive/10 text-positive border border-positive/30'
                      : 'bg-negative/10 text-negative border border-negative/30'
                  }`}
                >
                  {selectedPlay.trade_type || selectedPlay.action}
                </span>
                {selectedPlay.technical_indicators?.ma_alignment && (
                  <span className="text-micro text-accent bg-accent-dim px-2 py-0.5 rounded border border-line">
                    {selectedPlay.technical_indicators.ma_alignment}
                  </span>
                )}
              </div>
              <button
                onClick={() => setSelectedPlay(null)}
                className="text-ink-dim hover:text-ink font-bold text-xs bg-overlay hover:bg-overlay px-2.5 py-1 rounded-lg cursor-pointer"
              >
                CLOSE
              </button>
            </div>

            {/* Position Size Calculator Inputs */}
            <div className="py-3 border-t border-line space-y-2">
              <div className="flex items-center justify-between gap-3 text-micro">
                <span className="flex min-w-0 flex-col">
                  <span className="text-ink-dim">Capital to size against</span>
                  <span className="text-ink-mute">
                    {capitalIsFromBook ? 'from the trading book' : 'entered by you'}
                  </span>
                </span>
                <div className="flex items-center gap-1 rounded border border-line-strong bg-raised px-2 py-1">
                  <span className="text-ink-mute">$</span>
                  <label className="sr-only" htmlFor="sizing-capital">
                    Capital to size against
                  </label>
                  <input
                    id="sizing-capital"
                    type="number"
                    value={portfolioCapital}
                    onChange={(e) => setCapitalOverride(Math.max(1000, Number(e.target.value)))}
                    className="w-24 bg-transparent text-right font-semibold text-ink outline-none"
                  />
                  {!capitalIsFromBook && (
                    <button
                      onClick={() => setCapitalOverride(null)}
                      title="Size against the trading book again"
                      className="cursor-pointer text-accent hover:text-ink"
                    >
                      reset
                    </button>
                  )}
                </div>
              </div>

              {/* Calculated Sizing Outputs */}
              {modalCalculations && (
                <div className="grid grid-cols-4 gap-2 text-micro pt-1 border-t border-line">
                  <div>
                    <span className="text-ink-mute block">Position size</span>
                    <span className="text-accent font-bold">
                      {formatCurrency(Number(modalCalculations.posSizeUsd), { compact: false })}
                    </span>
                  </div>
                  <div>
                    <span className="text-ink-mute block">Units / shares</span>
                    <span className="text-ink font-bold">{modalCalculations.shares}</span>
                  </div>
                  <div>
                    <span className="text-ink-mute block">Max risk</span>
                    <span className="text-negative font-bold">
                      {formatCurrency(-Number(modalCalculations.maxRiskUsd), { compact: false })}
                    </span>
                  </div>
                  <div>
                    <span className="text-ink-mute block">Target profit</span>
                    <span className="text-positive font-bold">
                      {formatCurrency(Number(modalCalculations.maxProfitUsd), {
                        compact: false,
                        signed: true,
                      })}
                    </span>
                  </div>
                </div>
              )}
            </div>

            {/* Moving Average Distance Breakdown Grid */}
            <div className="py-3 border-t border-line space-y-2 text-micro">
              <div className="flex items-center justify-between">
                <span className="text-accent font-bold">
                  Distance from moving averages
                </span>
                <span className="px-2 py-0.5 rounded text-micro font-bold bg-accent-dim text-accent">
                  REGIME: {selectedPlay.technical_indicators?.ma_alignment ?? ABSENT}
                </span>
              </div>
              <div className="grid grid-cols-3 gap-2">
                <div className="py-2 border-t border-line">
                  <span className="text-ink-mute block">SMA 20 distance</span>
                  <span
                    className={`font-bold ${
                      selectedPlay.technical_indicators?.dist_sma_20_pct === undefined
                        ? 'text-ink-mute'
                        : selectedPlay.technical_indicators.dist_sma_20_pct >= 0
                          ? 'text-positive'
                          : 'text-negative'
                    }`}
                  >
                    {selectedPlay.technical_indicators?.dist_sma_20_pct !== undefined
                      ? `${selectedPlay.technical_indicators.dist_sma_20_pct > 0 ? '+' : ''}${selectedPlay.technical_indicators.dist_sma_20_pct}%`
                      : ABSENT}
                  </span>
                </div>
                <div className="py-2 border-t border-line">
                  <span className="text-ink-mute block">SMA 50 distance</span>
                  <span
                    className={`font-bold ${
                      selectedPlay.technical_indicators?.dist_sma_50_pct === undefined
                        ? 'text-ink-mute'
                        : selectedPlay.technical_indicators.dist_sma_50_pct >= 0
                          ? 'text-positive'
                          : 'text-negative'
                    }`}
                  >
                    {selectedPlay.technical_indicators?.dist_sma_50_pct !== undefined
                      ? `${selectedPlay.technical_indicators.dist_sma_50_pct > 0 ? '+' : ''}${selectedPlay.technical_indicators.dist_sma_50_pct}%`
                      : ABSENT}
                  </span>
                </div>
                <div className="py-2 border-t border-line">
                  <span className="text-ink-mute block">SMA 200 distance</span>
                  <span
                    className={`font-bold ${
                      selectedPlay.technical_indicators?.dist_sma_200_pct === undefined
                        ? 'text-ink-mute'
                        : selectedPlay.technical_indicators.dist_sma_200_pct >= 0
                          ? 'text-positive'
                          : 'text-negative'
                    }`}
                  >
                    {selectedPlay.technical_indicators?.dist_sma_200_pct !== undefined
                      ? `${selectedPlay.technical_indicators.dist_sma_200_pct > 0 ? '+' : ''}${selectedPlay.technical_indicators.dist_sma_200_pct}%`
                      : ABSENT}
                  </span>
                </div>
              </div>
            </div>

            {/* GARCH Volatility Cone Tranche Exits */}
            {selectedPlay.volatility_cone && (
              <div className="p-3 bg-page rounded-md border border-caution/30 space-y-1.5 text-micro">
                <div className="flex items-center justify-between text-caution font-bold">
                  <span>GARCH(1,1) VOLATILITY CONE TRANCHE EXITS</span>
                  <span>
                    COND VOL:{' '}
                    {formatPercent(selectedPlay.volatility_cone.cond_volatility_pct, {
                      decimals: 2,
                    })}
                  </span>
                </div>
                <div className="grid grid-cols-3 gap-2">
                  <div className="py-2 border-t border-line">
                    <span className="text-ink-dim block">TP1 (1.0&sigma; / 33%)</span>
                    <span className="text-positive font-bold">
                      {selectedPlay.volatility_cone.tp1_sigma_1_0 != null
                        ? formatCurrency(selectedPlay.volatility_cone.tp1_sigma_1_0)
                        : ABSENT}
                    </span>
                  </div>
                  <div className="py-2 border-t border-line">
                    <span className="text-ink-dim block">TP2 (2.0&sigma; / 33%)</span>
                    <span className="text-positive font-bold">
                      {selectedPlay.volatility_cone.tp2_sigma_2_0 != null
                        ? formatCurrency(selectedPlay.volatility_cone.tp2_sigma_2_0)
                        : ABSENT}
                    </span>
                  </div>
                  <div className="py-2 border-t border-line">
                    <span className="text-ink-dim block">TP3 (3.0&sigma; / 34%)</span>
                    <span className="text-accent font-bold">
                      {selectedPlay.volatility_cone.tp3_sigma_3_0 != null
                        ? formatCurrency(selectedPlay.volatility_cone.tp3_sigma_3_0)
                        : ABSENT}
                    </span>
                  </div>
                </div>
              </div>
            )}

            {/* Trade Levels & Risk Metrics */}
            <div className="grid grid-cols-2 gap-2 py-3 border-t border-line text-micro">
              <div>
                <span className="text-ink-dim">Entry price:</span>{' '}
                <span className="text-ink font-bold">${selectedPlay.entry_level}</span>
              </div>
              <div>
                <span className="text-ink-dim">Target price:</span>{' '}
                <span className="text-positive font-bold">${selectedPlay.target_price}</span>
              </div>
              <div>
                <span className="text-ink-dim">Stop loss:</span>{' '}
                <span className="text-negative font-bold">${selectedPlay.stop_loss}</span>
              </div>
              <div>
                <span className="text-ink-dim">Stop multiplier:</span>{' '}
                <span className="text-caution font-bold">
                  {formatNumber(selectedPlay.microstructure_stop_multiplier, { decimals: 2 })}x ATR
                </span>
              </div>
            </div>

            {/* Rationale */}
            <div className="space-y-1">
              <span className="text-ink-dim block text-micro">Why the model suggests it:</span>
              <p className="text-ink font-sans text-micro leading-relaxed bg-page p-3 rounded-md border border-line">
                {selectedPlay.quantitative_rationale}
              </p>
            </div>

            {/* Action Buttons */}
            <div className="flex flex-col gap-2 pt-2">
              <div className="flex items-center gap-2">
                <button
                  onClick={() => handleExecuteOrder(selectedPlay)}
                  className="flex-1 py-3 rounded-md bg-positive text-page font-extrabold text-xs hover:brightness-110 transition-colors cursor-pointer flex items-center justify-center gap-2"
                >
                  <span>
                    <IconSignal className="inline-block shrink-0" />
                  </span>
                  <span>Place this paper order</span>
                </button>
                <button
                  onClick={() => setSelectedPlay(null)}
                  className="py-3 px-4 rounded-md bg-raised text-ink-dim border border-line-strong text-xs font-bold hover:bg-overlay cursor-pointer"
                >
                  CANCEL
                </button>
              </div>

              <button
                onClick={() => setExplainingSignal(selectedPlay.ticker)}
                className="w-full py-2 rounded-md bg-accent-dim border border-line-accent text-accent text-xs font-bold hover:bg-accent-dim transition-colors cursor-pointer flex items-center justify-center gap-2"
              >
                <span>
                  <IconTarget className="inline-block shrink-0" />
                </span>
                <span>How this was worked out</span>
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Model Explainability Modal */}
      {explainingSignal && (
        <ExplainabilityModal
          signalId={explainingSignal}
          onClose={() => setExplainingSignal(null)}
        />
      )}
    </Card>
  );
}
