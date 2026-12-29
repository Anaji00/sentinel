'use client';

import { ABSENT, formatNumber, formatPercent } from '../lib/format';
import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import {
  X,
  Cpu,
  Activity,
  Database,
  CheckCircle,
  Layers,
  Clock,
} from 'lucide-react';
import { Badge } from './ui/Badge';
import { useDialog } from './ui/useDialog';

/** One dimension the scorer measured, and its share of what it measured.
 *
 *  `model_weight` is gone because there was no model to weight: the server
 *  published a fixed 0.40 / 0.30 / 0.20 / 0.10 against a streaming RRCF scorer
 *  that has no such linear composite, and substituted plausible constants --
 *  2.4, 0.35, 0.5, 35.0 -- for whichever inputs the event did not carry.
 *
 *  `contribution_pct` is null when every measured dimension came back zero: a
 *  share of nothing is undefined, not 0%. */
interface FactorAttribution {
  factor_key: string;
  label: string;
  raw_subscore: number;
  contribution_pct: number | null;
}

interface ScoreAdjustment {
  step: number;
  action: string;
  score_before: number;
  delta: number;
  score_after: number;
  reason: string;
}

interface ProvenanceData {
  source_collector: string | null;
  event_id: string;
  ingest_timestamp: string | null;
  payload_hash: string;
  processing_latency_ms: number;
  /** Null until a quality signal is actually measured. */
  data_quality_score: number | null;
  admiralty_code?: string | null;
  freshness_sec?: number | null;
  corroborating_sources?: string[];
}

interface EvidenceChainLink {
  seq: number;
  kind: string;
  source: string;
  ref_id: string;
  summary: string;
  admiralty_code: string;
  observed_at?: string | null;
  url?: string | null;
  link_hash: string;
}

interface EvidenceChainPayload {
  alert_id: string;
  chain_verified: boolean;
  head_hash?: string | null;
  steps?: EvidenceChainLink[];
}

/** Mirrors the drift status published by the telemetry worker. */
type DriftState = 'STABLE' | 'SLIGHT_DRIFT' | 'SIGNIFICANT_DRIFT' | 'INITIALIZING' | 'UNKNOWN';

interface ModelCard {
  model_name: string;
  model_family: string;
  feature_schema_version: string;
  features_used: string[];
  training_window: string;
  model_drift_status: {
    /** Null when drift has not been evaluated -- absence, not stability. */
    psi_score: number | null;
    drift_state: DriftState;
    psi_threshold?: number;
    baseline_count?: number | null;
    current_count?: number | null;
    last_evaluated: string | null;
    detail?: string;
  };
}

interface SignalExplainResponse {
  signal_id: string;
  ticker: string;
  generated_at?: string;
  strategy?: string;
  bars_used?: number;
  bar_range?: { from?: string; to?: string };
  deterministic_math_audit: {
    current_price?: number | null;
    atr_14?: number | null;
    stop_distance?: number | null;
    stop_formula?: string;
    calculated_stop_loss?: number | null;
    target_multiplier?: number | null;
    target_formula?: string;
    calculated_target_price?: number | null;
    half_kelly_inputs?: {
      empirical_win_rate_W?: number | null;
      payoff_ratio_R?: number | null;
      raw_kelly_pct?: number | null;
      half_kelly_clamped_pct?: number | null;
      note?: string;
    };
  };
  technical_indicator_inputs?: {
    rsi_14?: number | null;
    ema_12?: number | null;
    ema_26?: number | null;
    ma_alignment?: string | null;
    sma_200?: number | null;
    dist_sma_200_pct?: number | null;
    fib_support_0_618?: number | null;
  };
  graph_topology_precheck?: Record<string, unknown> | null;
  feature_flag_status?: Record<string, unknown> | null;
}

interface ExplainResponse {
  event_id: string;
  entity: string;
  event_type: string;
  overall_anomaly_score: number;
  is_significant: boolean;
  factor_attribution: FactorAttribution[];
  score_adjustments: ScoreAdjustment[];
  provenance: ProvenanceData;
  model_card: ModelCard;
  market_microstructure: Record<string, unknown>;
  /** Which estimator produced the score, and how much of the history it
   *  wanted was available. A 0.4 from a warm-up curve and a 0.4 from a full
   *  percentile window are different claims. Null on events whose scorer
   *  records no breakdown. */
  score_basis?: string | null;
  score_coverage_fraction?: number | null;
  calibrated_p_big_move?: number | null;
  score_health?: {
    status: 'healthy' | 'known_issue' | 'degraded';
    events?: number | null;
    problems?: string[];
    known?: string | null;
    checked_at?: string | null;
  } | null;
  evidence_chain?: EvidenceChainPayload | null;
  /** Present when `/explain/signal/{id}` responds instead of `/explain/event/{id}`. */
  ticker?: string;
  strategy?: string;
  bars_used?: number;
  bar_range?: { from?: string; to?: string };
  deterministic_math_audit?: SignalExplainResponse['deterministic_math_audit'];
  technical_indicator_inputs?: SignalExplainResponse['technical_indicator_inputs'];
  graph_topology_precheck?: Record<string, unknown> | null;
  feature_flag_status?: Record<string, unknown> | null;
}

interface ExplainabilityModalProps {
  eventId?: string;
  signalId?: string;
  onClose: () => void;
}

export default function ExplainabilityModal({
  eventId,
  signalId,
  onClose,
}: ExplainabilityModalProps) {
  const targetPath = eventId
    ? `/explain/event/${eventId}`
    : `/explain/signal/${signalId || 'NVDA'}`;
  const { data, isLoading } = useSWR<ExplainResponse>(targetPath, fetcher);
  const mathAudit = data?.deterministic_math_audit;
  const techInputs = data?.technical_indicator_inputs;
  const kelly = mathAudit?.half_kelly_inputs;

  // Escape, focus trap, focus restore, backdrop dismiss. This overlay had
  // none of them: a keyboard user could tab out of it into the page behind,
  // which is still focusable and now invisible under the backdrop.
  const dialog = useDialog(true, onClose, 'Signal explanation');

  return (
    <div
      className="fixed inset-0 z-50 bg-black/80 flex items-center justify-center p-4"
      {...dialog.overlayProps}
    >
      <div
        className="bg-raised border border-accent/40 rounded-md max-w-2xl w-full p-6 space-y-5 text-xs text-ink max-h-[90vh] overflow-y-auto custom-scrollbar"
        {...dialog.panelProps}
      >
        {/* Modal Header */}
        <div className="flex items-center justify-between border-b border-line/80 pb-4">
          <div className="flex items-center gap-3">
            <div className="border-t border-ink py-3 text-accent">
              <Cpu className="w-5 h-5" />
            </div>
            <div>
              <div className="flex items-center gap-2">
                <h3 className="text-head font-bold leading-tight text-ink">Explain Computation & Model Card</h3>
                <Badge variant="live">Audit trail</Badge>
              </div>
              <p className="text-micro text-ink-dim">
                Target:{' '}
                <span className="text-accent font-semibold">
                  {data?.entity || data?.ticker || eventId || signalId || 'SYSTEM_SIGNAL'}
                </span>
              </p>
            </div>
          </div>
          <button
            onClick={onClose}
            className="p-1.5 rounded-lg bg-raised border border-line text-ink-dim hover:text-ink hover:bg-overlay transition-all cursor-pointer"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        {isLoading && !data ? (
          <div className="py-12 flex flex-col items-center justify-center gap-3 text-ink-dim">
            <Activity className="w-6 h-6 animate-spin text-accent" />
            <span>Hydrating mathematical factor attribution & model card...</span>
          </div>
        ) : !data ? (
          /* No explanation is a state of its own, and it had none.
           *
           * `error` is declared and can never be set: the shared fetcher
           * catches every failure and returns null, so a 404, a 503 and a
           * working response with nothing in it all arrived here identically.
           * The panel then rendered its full frame -- score, waterfall,
           * timeline, model card -- against `data?.` optional chaining, which
           * reads as an event that was examined and found unremarkable rather
           * than as one that was never read. On this panel above all others,
           * those two must not look the same. */
          <div className="py-12 flex flex-col items-center justify-center gap-2 text-ink-dim">
            <span className="text-ink-dim font-bold">No explanation yet</span>
            <span className="text-micro text-center max-w-sm">
              The server returned no derivation for this {eventId ? 'event' : 'signal'}. Nothing
              below would be a description of it.
            </span>
          </div>
        ) : mathAudit ? (
          <div className="space-y-5">
            <div className="grid grid-cols-3 gap-3">
              <div className="border-t border-line py-3">
                <div className="text-micro text-ink-dim">Current Price</div>
                <div className="text-lg font-bold text-ink mt-1 tabular-nums">
                  {mathAudit.current_price != null ? `$${formatNumber(mathAudit.current_price, { decimals: 2 })}` : ABSENT}
                </div>
                <div className="text-micro text-ink-mute mt-0.5">
                  ATR(14): {formatNumber(mathAudit.atr_14, { decimals: 2 })}
                </div>
              </div>
              <div className="border-t border-line py-3">
                <div className="text-micro text-ink-dim">Stop Loss</div>
                <div className="text-lg font-bold text-negative mt-1 tabular-nums">
                  {mathAudit.calculated_stop_loss != null ? `$${formatNumber(mathAudit.calculated_stop_loss, { decimals: 2 })}` : ABSENT}
                </div>
                <div className="text-micro text-ink-mute mt-0.5">{mathAudit.stop_formula ?? ABSENT}</div>
              </div>
              <div className="border-t border-line py-3">
                <div className="text-micro text-ink-dim">Target Price</div>
                <div className="text-lg font-bold text-positive mt-1 tabular-nums">
                  {mathAudit.calculated_target_price != null ? `$${formatNumber(mathAudit.calculated_target_price, { decimals: 2 })}` : ABSENT}
                </div>
                <div className="text-micro text-ink-mute mt-0.5">{mathAudit.target_formula ?? ABSENT}</div>
              </div>
            </div>

            <div className="border-t border-line py-3 space-y-2">
              <div className="flex items-center justify-between">
                <span className="text-xs font-bold text-ink">{data.strategy ?? 'Deterministic Math Audit'}</span>
                <span className="text-micro text-ink-mute">
                  {data.bars_used != null ? `${data.bars_used} bars` : ABSENT}
                </span>
              </div>
              {kelly && (
                <div className="grid grid-cols-2 gap-2 text-micro border-t border-line/60 pt-2">
                  <div>
                    <span className="text-ink-dim">Empirical Win Rate:</span>{' '}
                    <span className="font-semibold text-ink">
                      {kelly.empirical_win_rate_W != null
                        ? formatPercent(kelly.empirical_win_rate_W, { from: 'ratio', decimals: 1 })
                        : ABSENT}
                    </span>
                  </div>
                  <div>
                    <span className="text-ink-dim">Half-Kelly Size:</span>{' '}
                    <span className="font-semibold text-ink">
                      {kelly.half_kelly_clamped_pct != null
                        ? `${formatNumber(kelly.half_kelly_clamped_pct, { decimals: 2 })}%`
                        : ABSENT}
                    </span>
                  </div>
                  {kelly.note && <p className="col-span-2 text-ink-mute">{kelly.note}</p>}
                </div>
              )}
            </div>

            {techInputs && (
              <div className="border-t border-line py-3 space-y-2 text-micro">
                <div className="text-xs font-bold text-ink">Technical Indicator Inputs</div>
                <div className="grid grid-cols-3 gap-2">
                  <div>
                    <span className="text-ink-dim block">RSI(14)</span>
                    <span className="font-semibold text-ink">{formatNumber(techInputs.rsi_14, { decimals: 1 })}</span>
                  </div>
                  <div>
                    <span className="text-ink-dim block">MA Alignment</span>
                    <span className="font-semibold text-ink">{techInputs.ma_alignment ?? ABSENT}</span>
                  </div>
                  <div>
                    <span className="text-ink-dim block">Dist SMA 200</span>
                    <span className="font-semibold text-ink">
                      {techInputs.dist_sma_200_pct != null
                        ? `${techInputs.dist_sma_200_pct > 0 ? '+' : ''}${formatNumber(techInputs.dist_sma_200_pct, { decimals: 1 })}%`
                        : ABSENT}
                    </span>
                  </div>
                </div>
              </div>
            )}
          </div>
        ) : (
          <div className="space-y-5">
            {/* Overall Anomaly & Governance Status Banner */}
            <div className="grid grid-cols-3 gap-3">
              <div className="border-t border-line py-3 ">
                <div className="text-micro text-ink-dim">
                  Anomaly Score
                </div>
                <div className="text-lg font-bold text-accent mt-1">
                  {formatPercent(data?.overall_anomaly_score, { from: 'ratio', decimals: 1 })}
                </div>
                {/* Significance comes from the backend, which applies the
                    threshold. It was previously asserted unconditionally. */}
                {data?.is_significant === true ? (
                  <div className="text-micro text-positive flex items-center gap-1 mt-0.5">
                    <CheckCircle className="w-3 h-3" /> Statistically Significant
                  </div>
                ) : data?.is_significant === false ? (
                  <div className="text-micro text-ink-mute mt-0.5">
                    Below significance threshold
                  </div>
                ) : (
                  <div className="text-micro text-ink-mute mt-0.5">Significance not reported</div>
                )}
                {(data?.score_basis ||
                  data?.score_coverage_fraction != null ||
                  data?.calibrated_p_big_move != null ||
                  data?.score_health) && (
                  <div className="mt-1.5 space-y-1 border-t border-line/60 pt-1.5 text-micro text-ink-dim">
                    {data.calibrated_p_big_move != null && Number.isFinite(data.calibrated_p_big_move) && (
                      <div className="flex items-center justify-between gap-2">
                        <span>Calibrated P(big move)</span>
                        <span className="font-mono font-semibold tabular-nums text-ink">
                          {formatPercent(data.calibrated_p_big_move, { from: 'ratio', decimals: 1 })}
                        </span>
                      </div>
                    )}
                    {data.score_basis && (
                      <div>
                        Basis: <span className="font-mono text-ink">{data.score_basis.replace(/_/g, ' ')}</span>
                      </div>
                    )}
                    {data.score_coverage_fraction != null && Number.isFinite(data.score_coverage_fraction) && (
                      <div className="space-y-0.5">
                        <div className="flex items-center justify-between gap-2">
                          <span>History coverage</span>
                          <span className="font-mono tabular-nums text-ink">
                            {formatPercent(data.score_coverage_fraction, { from: 'ratio', decimals: 0 })}
                          </span>
                        </div>
                        <div className="h-1 w-full overflow-hidden rounded-full bg-inset" aria-hidden="true">
                          <div
                            className={`h-full rounded-full ${data.score_coverage_fraction >= 0.8 ? 'bg-positive' : 'bg-caution'}`}
                            style={{ width: `${Math.max(2, Math.min(100, data.score_coverage_fraction * 100))}%` }}
                          />
                        </div>
                      </div>
                    )}
                    {data.score_health && (
                      <div className="pt-0.5 space-y-0.5">
                        <Badge
                          variant={
                            data.score_health.status === 'healthy'
                              ? 'success'
                              : data.score_health.status === 'known_issue'
                                ? 'warning'
                                : 'anomaly'
                          }
                        >
                          {data.score_health.status === 'healthy'
                            ? 'Feed score healthy'
                            : data.score_health.status === 'known_issue'
                              ? 'Known score cap'
                              : 'Score ranking degraded'}
                        </Badge>
                        {data.score_health.problems && data.score_health.problems.length > 0 && (
                          <div className="text-ink-mute leading-snug">{data.score_health.problems[0]}</div>
                        )}
                      </div>
                    )}
                  </div>
                )}
              </div>

              <div className="border-t border-line py-3 ">
                <div className="text-micro text-ink-dim">
                  Model Stability
                </div>
                <div
                  className={`text-lg font-bold mt-1 ${
                    data?.model_card?.model_drift_status?.drift_state === 'STABLE'
                      ? 'text-positive'
                      : data?.model_card?.model_drift_status?.drift_state === 'SIGNIFICANT_DRIFT'
                        ? 'text-negative'
                        : data?.model_card?.model_drift_status?.drift_state === 'SLIGHT_DRIFT'
                          ? 'text-caution'
                          : 'text-ink-dim'
                  }`}
                >
                  {data?.model_card?.model_drift_status?.drift_state ?? ABSENT}
                </div>
                <div className="text-micro text-ink-dim mt-0.5">
                  PSI:{' '}
                  {formatNumber(data?.model_card?.model_drift_status?.psi_score, { decimals: 4 })}
                  {''}(Threshold{' '}
                  {formatNumber(data?.model_card?.model_drift_status?.psi_threshold ?? 0.25, {
                    decimals: 2,
                  })}
                  )
                </div>
              </div>

              <div className="border-t border-line py-3 ">
                <div className="text-micro text-ink-dim">
                  Latency & Hash
                </div>
                <div className="text-lg font-bold text-caution mt-1">
                  {formatNumber(data?.provenance?.processing_latency_ms, { decimals: 2 })}
                  <span className="text-xs text-ink-mute ml-0.5">ms</span>
                </div>
                <div
                  className="text-micro text-ink-dim truncate mt-0.5"
                  title={data?.provenance?.payload_hash}
                >
                  {data?.provenance?.payload_hash?.slice(0, 14)}...
                </div>
              </div>
            </div>

            {/* Factor Attribution Waterfall */}
            <div className="border-t border-line py-3 space-y-3">
              <div className="flex items-center justify-between">
                <span className="text-xs font-bold text-ink flex items-center gap-2">
                  <Layers className="w-4 h-4 text-accent" />
                  Factor Attribution Waterfall
                </span>
                <span className="text-micro text-ink-dim">Relative Weight Contribution (%)</span>
              </div>

              <div className="space-y-2.5">
                {(data?.factor_attribution || []).map((f, idx) => (
                  <div key={idx} className="space-y-1">
                    <div className="flex justify-between text-micro">
                      <span className="text-ink-dim">{f.label}</span>
                      <span className="text-accent font-bold">
                        {f.contribution_pct === null ? '--' : `${f.contribution_pct}%`}
                      </span>
                    </div>
                    <div className="w-full bg-raised rounded-full h-2 overflow-hidden border border-line">
                      <div
                        className="h-full bg-accent rounded-full transition-all duration-500"
                        style={{ width: `${Math.min(100, f.contribution_pct ?? 0)}%` }}
                      />
                    </div>
                  </div>
                ))}
              </div>
            </div>

            {/* Step-by-Step Score Derivation Timeline */}
            <div className="border-t border-line py-3 space-y-3">
              <div className="flex items-center justify-between">
                <span className="text-xs font-bold text-ink flex items-center gap-2">
                  <Clock className="w-4 h-4 text-caution" />
                  Score Derivation Timeline
                </span>
                {/* However many steps there were. The server used to emit a
                    fixed four, and this badge was written to match. */}
                <Badge variant="neutral">{(data?.score_adjustments || []).length} STEPS</Badge>
              </div>

              <div className="space-y-2">
                {(data?.score_adjustments || []).map((step, idx) => (
                  <div
                    key={idx}
                    className="flex items-center justify-between border-t border-line/60 py-2 text-micro"
                  >
                    <div className="flex items-center gap-2.5">
                      <span className="w-5 h-5 rounded-full bg-overlay text-ink-dim flex items-center justify-center font-bold text-micro">
                        {step.step}
                      </span>
                      <div>
                        <div className="text-ink font-semibold">{step.action}</div>
                        <div className="text-micro text-ink-dim">{step.reason}</div>
                      </div>
                    </div>
                    <div className="text-right">
                      <span
                        className={`font-bold ${
                          step.delta > 0
                            ? 'text-positive'
                            : step.delta < 0
                              ? 'text-negative'
                              : 'text-ink-dim'
                        }`}
                      >
                        {step.delta > 0 ? `+${step.delta.toFixed(2)}` : step.delta.toFixed(2)}
                      </span>
                      <div className="text-micro text-ink-dim">
                        Score: {step.score_after.toFixed(2)}
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            </div>

            {/* Verifiable OSINT Evidence Chain */}
            {data?.evidence_chain?.steps && data.evidence_chain.steps.length > 0 && (
              <div className="border-t border-line py-3 space-y-3">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-bold text-ink flex items-center gap-2">
                    <CheckCircle className="w-4 h-4 text-positive" />
                    Verifiable Evidence Chain
                  </span>
                  <Badge variant={data.evidence_chain.chain_verified ? 'live' : 'neutral'}>
                    {data.evidence_chain.chain_verified ? 'HASH VERIFIED' : 'UNVERIFIED'}
                  </Badge>
                </div>
                <div className="space-y-1.5">
                  {data.evidence_chain.steps.map((link) => (
                    <div
                      key={link.seq}
                      className="flex items-start justify-between gap-2 border-t border-line/60 py-2 text-micro"
                    >
                      <div className="min-w-0">
                        <div className="text-ink font-semibold">
                          [{link.admiralty_code}] {link.source} · {link.ref_id}
                        </div>
                        <div className="text-ink-dim">{link.summary}</div>
                      </div>
                      <span className="font-mono text-ink-mute shrink-0" title={link.link_hash}>
                        {link.link_hash.slice(0, 10)}
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            )}

            {/* Model Card Metadata */}
            <div className="border-t border-line py-3 space-y-3">
              <div className="flex items-center justify-between">
                <span className="text-xs font-bold text-ink flex items-center gap-2">
                  <Database className="w-4 h-4 text-positive" />
                  Model Specification Card
                </span>
                {/* Schema version, not a governance verdict. The card
                    previously showed a hardcoded "VALIDATED" badge, which
                    asserted an approval that no system in the platform grants. */}
                <span className="text-micro text-ink-dim font-semibold">
                  SCHEMA {data?.model_card?.feature_schema_version ?? ABSENT}
                </span>
              </div>

              <div className="grid grid-cols-2 gap-2 text-micro bg-raised/40 p-3 rounded-lg border border-line/50">
                <div>
                  <span className="text-ink-dim">Model Name:</span>
                  <div className="text-ink font-semibold">{data?.model_card?.model_name}</div>
                </div>
                <div>
                  <span className="text-ink-dim">Schema Version:</span>
                  <div className="text-ink font-semibold">
                    {data?.model_card?.feature_schema_version}
                  </div>
                </div>
                <div className="col-span-2">
                  <span className="text-ink-dim">Model Family:</span>
                  <div className="text-ink-dim text-micro">{data?.model_card?.model_family}</div>
                </div>
                <div className="col-span-2">
                  <span className="text-ink-dim">Features Evaluated:</span>
                  <div className="flex flex-wrap gap-1 mt-1">
                    {(data?.model_card?.features_used || []).map((feat, i) => (
                      <span
                        key={i}
                        className="px-1.5 py-0.5 rounded bg-overlay text-micro text-accent font-mono"
                      >
                        {feat}
                      </span>
                    ))}
                  </div>
                </div>
              </div>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
