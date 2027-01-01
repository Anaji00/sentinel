'use client';

/**
 * Plain-English stock summary header for /stock/[ticker] and Desk Hub.
 *
 * Reads:
 *   - GET /intel/stock-signals/{ticker}   (verdict, 5-day expected swing, big-money flow, squeeze risk)
 *   - GET /intel/timeline/{ticker}        (90-day close + smoothed trend with verified event pins)
 *   - GET /predictions/model/{ticker}     (what stands out about this stock in plain words)
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { Activity, AlertTriangle, TrendingUp, TrendingDown } from 'lucide-react';
import { fetcher } from '../lib/api';
import { formatAge, formatDate, formatNumber, formatPercent } from '../lib/format';
import { POLL } from './ui/DataProvider';
import { PALETTE_HEX } from '../lib/palette';
import type { StockSignalsResponse as IntelStockSignals } from '../lib/intelHub';
import { leanRecordWords, type LeanRecord } from '../lib/leanRecord';
import { CopyReceiptButton, type ReceiptPayload } from './ui/CopyReceiptButton';

type Crowding13F = IntelStockSignals['crowding_13f'];

export interface PlaceExposure {
  place: string;
  place_name: string;
  side: 'hurt' | 'helped' | 'both';
  reason: string;
  source: string;
  /** The day the reason was last checked, as YYYY-MM-DD. */
  checked: string;
  /** True when a crisis there made this stock's swing wider. */
  range_widened: boolean;
}

interface StockSignalsResponse {
  ticker: string;
  causal_brief?: {
    headline_verdict?: string;
    conviction_tier?: string;
    causal_chain?: unknown[];
    key_risks_and_confounders?: unknown[];
    watchlist_ripples?: { ticker: string; signal: string; move_pct?: number; gap_pct: number }[];
  };
  conviction?: {
    /** -100 to +100. */
    conviction_score?: number;
    direction?: string;
    veto_gates?: string[];
  };
  expected_move_band?: {
    horizon_days: number;
    base_symmetric_move_pct: number;
    expected_upside_pct: number;
    expected_downside_pct: number;
    skew_asymmetry_ratio: number;
    drivers?: string[];
  };
  smart_money_divergence?: {
    smart_money_regime?: string;
    battleground_intensity?: number;
    summary?: string;
  };
  squeeze?: {
    squeeze_score?: number;
    /** False when nothing about shorting was measured, so a score of 0 is not "low risk". */
    has_data?: boolean;
    short_veto_recommended?: boolean;
  };
  trend_regime?: {
    regime?: string;
    ret_5d_pct?: number;
    realized_vol_20d_pct?: number;
  };
  options_skew?: {
    regime?: string;
  };
  place_exposure?: PlaceExposure[];
  /** Sentences on what the platform's own prices say followed moves and filings like this stock's latest ones. */
  measured_notes?: string[];
  crowding_13f?: Crowding13F;
  /** When each source was last dated, null where it is not known. */
  data_health?: { as_of?: Record<string, string | null> };
}

interface TimelinePoint {
  day: string;
  close: number | null;
  kalman: number | null;
  volume: number | null;
}

interface TimelineMarker {
  day: string;
  kind: string;
  admiralty_code: string;
  headline: string;
  source: string;
  url?: string | null;
}

interface TimelineResponse {
  ticker: string;
  series: TimelinePoint[];
  markers: TimelineMarker[];
}

interface ModelTraitObj {
  feature?: string;
  rank?: number;
  text?: string;
}

interface ModelPredResponse {
  ticker?: string;
  traits?: Array<string | ModelTraitObj>;
  lean?: number;
}

function plainLabel(s?: string | null): string {
  if (!s) return '—';
  const map: Record<string, string> = {
    unanimous_bullish: 'Buying on every side',
    unanimous_bearish: 'Selling on every side',
    insider_vs_shorts_battleground: 'Insiders against short sellers',
    options_hedging_crowded_longs: 'Funds buying, options hedging',
    insider_distribution_into_institutions: 'Insiders selling to funds',
    insufficient_data: 'Not enough data',
    insufficient_history: 'Not enough history',
    steep_downside_skew: 'Paying up for protection',
    term_inverted: 'Near-term nerves',
    event_panic_hedging: 'Heavy downside hedging',
    upside_call_chase: 'Heavy call buying',
    vol_compression_coil: 'Quiet before a move',
    breakout_accumulation: 'Breaking out on volume',
    distribution_breakdown: 'Breaking down on volume',
    parabolic_exhaustion: 'Overextended',
    uptrend_steady: 'Steady uptrend',
    downtrend_steady: 'Steady downtrend',
    mean_reverting_chop: 'Sideways',
    short_veto_squeeze: 'High short-squeeze risk',
    long_veto_ofac_sanction: 'Sanctions flag',
    long_veto_crash_skew: 'Heavy crash hedging',
  };
  const key = s.toLowerCase().trim();
  if (map[key]) return map[key];
  return s.includes('_') ? s.replace(/_/g, ' ').replace(/^\w/, (c) => c.toUpperCase()) : s.charAt(0).toUpperCase() + s.slice(1);
}

/** Safely coerce backend trait or risk items (which may be strings OR dicts) into plain text. */
export function extractPlainText(item: unknown): string | null {
  if (typeof item === 'string') {
    const trimmed = item.trim();
    return trimmed ? plainLabel(trimmed) : null;
  }
  if (item && typeof item === 'object') {
    const obj = item as Record<string, unknown>;
    const candidate = obj.text ?? obj.summary ?? obj.reason ?? obj.label ?? obj.message;
    if (typeof candidate === 'string' && candidate.trim()) {
      return candidate.trim();
    }
  }
  return null;
}

function KalmanPriceChart({
  series,
  markers,
}: {
  series: TimelinePoint[];
  markers: TimelineMarker[];
}) {
  const valid = series.filter((p): p is TimelinePoint & { close: number } => typeof p.close === 'number');
  if (valid.length < 3) return null;

  const W = 1280;
  const H = 180;
  const PAD_X = 8;
  const PAD_Y = 12;

  const vals: number[] = [];
  for (const p of valid) {
    vals.push(p.close);
    if (typeof p.kalman === 'number') vals.push(p.kalman);
  }
  const min = Math.min(...vals);
  const max = Math.max(...vals);
  const span = Math.max(max - min, 1e-6);

  const xOf = (i: number) => PAD_X + (i / Math.max(1, valid.length - 1)) * (W - PAD_X * 2);
  const yOf = (v: number) => PAD_Y + (1 - (v - min) / span) * (H - PAD_Y * 2);

  const closePath = valid
    .map((p, i) => `${i === 0 ? 'M' : 'L'} ${xOf(i).toFixed(1)} ${yOf(p.close).toFixed(1)}`)
    .join(' ');

  const kalmanPts = valid
    .map((p, i) => (typeof p.kalman === 'number' ? { x: xOf(i), y: yOf(p.kalman) } : null))
    .filter((pt): pt is { x: number; y: number } => pt !== null);

  const kalmanPath = kalmanPts
    .map((pt, i) => `${i === 0 ? 'M' : 'L'} ${pt.x.toFixed(1)} ${pt.y.toFixed(1)}`)
    .join(' ');

  const dayIndex = new Map(valid.map((p, i) => [p.day, i]));
  const pinnedMarkers = markers
    .map((m) => {
      const idx = dayIndex.get(m.day);
      if (idx === undefined) return null;
      return { ...m, x: xOf(idx), y: yOf(valid[idx].close) };
    })
    .filter((m): m is TimelineMarker & { x: number; y: number } => m !== null)
    .slice(0, 12);

  const first = valid[0];
  const last = valid[valid.length - 1];
  const deltaPct = first.close > 0 ? ((last.close - first.close) / first.close) * 100 : 0;

  return (
    <div className="border-t border-line py-3 space-y-1.5">
      <div className="flex flex-wrap items-center justify-between gap-2 text-micro">
        <div className="flex flex-wrap items-center gap-3">
          <span className="font-mono text-ink-mute">
            {valid.length}-day price and trend
          </span>
          <span className="inline-flex items-center gap-1 text-ink-dim">
            <span className="h-0.5 w-3 bg-ink-dim inline-block" /> Close
          </span>
          <span className="inline-flex items-center gap-1 text-accent">
            <span className="h-0.5 w-3 bg-accent inline-block" /> Smoothed trend
          </span>
          {pinnedMarkers.length > 0 && (
            <span className="inline-flex items-center gap-1 text-caution">
              <span className="h-2 w-2 rounded-full bg-caution inline-block" /> {pinnedMarkers.length} filings/events
            </span>
          )}
        </div>
        <span className={`font-mono tabular-nums font-semibold ${deltaPct >= 0 ? 'text-positive' : 'text-negative'}`}>
          {deltaPct >= 0 ? '+' : ''}
          {deltaPct.toFixed(1)}% ({first.day.slice(5)} to {last.day.slice(5)})
        </span>
      </div>

      <svg
        viewBox={`0 0 ${W} ${H}`}
        className="block h-auto w-full"
        role="img"
        aria-label="Closing price and trend line with event pins"
      >
        <path d={closePath} fill="none" stroke={PALETTE_HEX.textSecondary} strokeWidth={1.8} opacity={0.65} />
        {kalmanPath && (
          <path d={kalmanPath} fill="none" stroke={PALETTE_HEX.accent} strokeWidth={2.8} />
        )}
        {pinnedMarkers.map((m, i) => (
          <g key={`${m.day}-${i}`}>
            <circle cx={m.x} cy={m.y} r={6} fill={PALETTE_HEX.caution} stroke={PALETTE_HEX.bgBase} strokeWidth={1}>
              <title>{`${m.day}: ${m.headline}`}</title>
            </circle>
          </g>
        ))}
      </svg>
    </div>
  );
}

/** Who holds the stock and how long they would take to leave. A fact and a caution, not a view on direction. */
export function InstitutionCrowding({ c }: { c: Crowding13F }) {
  if (c.days_to_exit === null && c.top_holders.length === 0) return null;
  const crowded = c.regime === 'crowded_exit_risk';
  return (
    <div className="space-y-1 border-t border-line py-2 text-xs text-ink-dim">
      <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
        <span className="text-micro text-ink-mute">Institutions</span>
        {c.days_to_exit !== null && (
          <span className="text-ink">
            {c.days_to_exit.toFixed(c.days_to_exit < 10 ? 1 : 0)} days of normal trading to sell everything they hold
          </span>
        )}
        {crowded && (
          <span className="inline-flex items-center gap-1 rounded border border-caution/40 bg-caution/10 px-1.5 py-0.5 text-micro text-ink">
            <AlertTriangle className="h-3 w-3 text-caution shrink-0" aria-hidden="true" />
            Crowded
          </span>
        )}
      </div>
      {crowded && (
        <p>
          That is among the longest fifth of large companies. Stocks like this have tended to fall harder when many funds sell at once. It does
          not say which way the price goes, and it has not been tested on Sentinel&apos;s own data.
        </p>
      )}
      {c.top_holders.length > 0 && (
        <p>Largest holders, as a share of what funds hold and not of the whole company: {c.top_holders.map((h) => `${h.name} (${h.share_pct.toFixed(1)}%)`).join(', ')}</p>
      )}
      {c.period && <p className="text-micro text-ink-mute">From 13F filings for the quarter ending {c.period}. The ownership chart counts every share of the company, so its figures differ.</p>}
    </div>
  );
}

const SIDE_WORDS: Record<PlaceExposure['side'], { word: string; swing: string }> = {
  hurt: { word: 'Can be hurt by a closure', swing: 'the downside of the swing above is' },
  helped: { word: 'Can gain from a closure', swing: 'the upside of the swing above is' },
  both: { word: 'Pulled both ways by a closure', swing: 'both sides of the swing above are' },
};

/** Which strait this stock depends on, why, and whether that moved the swing shown above. */
export function PlaceExposureLine({ e }: { e: PlaceExposure }) {
  return (
    <div className="space-y-1 border-t-2 border-ink pt-2 text-xs text-ink-dim">
      <div className="text-micro text-ink-mute">
        <Link href={`/places/${encodeURIComponent(e.place)}`} className="text-accent hover:underline">
          {e.place_name}
        </Link>
        {' · '}
        {SIDE_WORDS[e.side].word}
      </div>
      <p>
        {e.reason}{' '}
        {e.source.startsWith('https://') && (
          <a href={e.source} target="_blank" rel="noopener noreferrer" className="text-accent hover:underline">
            Source
          </a>
        )}
        <span className="text-ink-mute"> Checked {formatDate(e.checked)}.</span>
      </p>
      {e.range_widened && (
        <p>
          A crisis pattern there is active, so {SIDE_WORDS[e.side].swing} one 10% step wider for it. That step is a fixed rule, not measured from past prices.
        </p>
      )}
    </div>
  );
}

const SOURCE_WORDS: [key: string, before: string][] = [
  ['options_surface', 'options prices from'],
  ['short_interest', 'short interest settled'],
  ['insider_transactions', 'latest insider trade on file'],
  ['osint_feeds', 'outage, jamming and disaster feeds read'],
];

/** The date of each source behind this summary. A source with no date says so, rather than passing for a current one. */
function SourceDates({ asOf }: { asOf: Record<string, string | null> }) {
  const words = SOURCE_WORDS.filter(([key]) => key in asOf).map(([key, before]) => {
    const at = asOf[key];
    if (!at) return `${before} unknown`;
    return `${before} ${at.length > 10 ? `${formatAge(at)} ago` : at}`;
  });
  if (!words.length) return null;
  return <p className="max-w-3xl text-xs text-ink-mute">How current this is: {words.join('; ')}.</p>;
}

export function StockIntelHeader({ ticker, showShare = false }: { ticker: string; showShare?: boolean }) {
  const sym = ticker.toUpperCase();

  const { data: sig, isLoading } = useSWR<StockSignalsResponse>(
    `/intel/stock-signals/${encodeURIComponent(sym)}`,
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  const { data: timeline } = useSWR<TimelineResponse>(
    `/intel/timeline/${encodeURIComponent(sym)}`,
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  const { data: modelPred } = useSWR<ModelPredResponse>(
    `/predictions/model/${encodeURIComponent(sym)}`,
    fetcher,
    { refreshInterval: POLL.slow, revalidateOnFocus: false },
  );

  const { data: leanRecord } = useSWR<LeanRecord>('/intel/stock-lean/record', fetcher, {
    refreshInterval: POLL.rare,
    revalidateOnFocus: false,
  });

  if (isLoading && !sig) {
    return <div className="panel p-4 sm:p-5 h-36 animate-pulse" />;
  }

  const brief = sig?.causal_brief;
  const band = sig?.expected_move_band;
  const conv = sig?.conviction;
  const sm = sig?.smart_money_divergence;
  const sq = sig?.squeeze;
  // Shown on 0 to 100, where 50 is no lean.
  const lean = typeof conv?.conviction_score === 'number' ? 50 + conv.conviction_score / 2 : null;
  const squeezeScore = sq?.has_data && typeof sq.squeeze_score === 'number' ? sq.squeeze_score : null;

  const traits = Array.isArray(modelPred?.traits)
    ? modelPred.traits.map(extractPlainText).filter((t): t is string => Boolean(t)).slice(0, 5)
    : [];

  const risks = Array.isArray(brief?.key_risks_and_confounders)
    ? brief.key_risks_and_confounders.map(extractPlainText).filter((r): r is string => Boolean(r)).slice(0, 3)
    : [];

  const direction = (conv?.direction || '').toLowerCase();
  const isBull = direction.includes('bull') || direction.includes('long') || direction.includes('up');
  const isBear = direction.includes('bear') || direction.includes('short') || direction.includes('down');

  const headlineSummary = !sig
    ? `The signals for ${sym} could not be read`
    : isBull
    ? `${sym} leans positive across recent data`
    : isBear
      ? `${sym} leans negative across recent data`
      : `${sym} has mixed signals right now`;

  const receipt: ReceiptPayload | null = sig && showShare
    ? {
        kicker: `${sym} SUMMARY`,
        headline: headlineSummary,
        subtitle: traits[0],
        stats: [
          {
            label: 'Signal score',
            value: lean !== null ? `${lean.toFixed(0)}/100` : '—',
            tone: isBull ? 'positive' : isBear ? 'negative' : 'neutral',
          },
          {
            label: `${band?.horizon_days ?? 5}-day swing`,
            value: band
              ? `${band.expected_downside_pct.toFixed(1)}% to +${band.expected_upside_pct.toFixed(1)}%`
              : '—',
            tone: 'caution',
          },
          {
            label: 'Big money flow',
            value: plainLabel(sm?.smart_money_regime),
            tone: 'neutral',
          },
          {
            label: 'Squeeze risk',
            value: squeezeScore !== null ? `${squeezeScore.toFixed(0)}/100` : '—',
            tone: sq?.short_veto_recommended ? 'negative' : 'neutral',
          },
        ],
        source: `Sentinel ${sym}`,
      }
    : null;

  const bandMax = band
    ? Math.max(Math.abs(band.expected_downside_pct), Math.abs(band.expected_upside_pct), 1)
    : 1;

  const vetoGates = Array.isArray(conv?.veto_gates)
    ? conv.veto_gates.map(extractPlainText).filter((v): v is string => Boolean(v))
    : [];

  const ret5d = typeof sig?.trend_regime?.ret_5d_pct === 'number' && Number.isFinite(sig.trend_regime.ret_5d_pct)
    ? sig.trend_regime.ret_5d_pct
    : null;
  const vol20d = typeof sig?.trend_regime?.realized_vol_20d_pct === 'number' && Number.isFinite(sig.trend_regime.realized_vol_20d_pct)
    ? sig.trend_regime.realized_vol_20d_pct
    : null;
  const skewRatio = typeof band?.skew_asymmetry_ratio === 'number' && Number.isFinite(band.skew_asymmetry_ratio)
    ? band.skew_asymmetry_ratio
    : null;
  const battleground = typeof sm?.battleground_intensity === 'number' && Number.isFinite(sm.battleground_intensity)
    ? sm.battleground_intensity
    : null;
  const leanProgressPct =
    leanRecord && leanRecord.status === 'collecting' && leanRecord.days_needed > 0
      ? Math.min(100, Math.max(0, Math.round((leanRecord.days_stored / leanRecord.days_needed) * 100)))
      : null;

  return (
    <section className="panel p-4 sm:p-5 space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div className="space-y-1 max-w-3xl">
          <h2 className="title-2 text-ink">{headlineSummary}</h2>
          {(sig?.trend_regime?.regime || ret5d !== null || vol20d !== null) && (
            <p className="pt-1 text-ink-dim flex flex-wrap items-center gap-x-3 gap-y-1">
              {sig?.trend_regime?.regime && (
                <span>Price pattern: {plainLabel(sig.trend_regime.regime).toLowerCase()}.</span>
              )}
              {ret5d !== null && (
                <span className={`font-mono tabular-nums text-xs ${ret5d >= 0 ? 'text-positive' : 'text-negative'}`}>
                  5d: {formatPercent(ret5d, { decimals: 1, signed: true })}
                </span>
              )}
              {vol20d !== null && (
                <span className="font-mono tabular-nums text-xs text-ink-mute">
                  20d vol: {formatPercent(vol20d, { decimals: 1 })}
                </span>
              )}
            </p>
          )}
        </div>
        {receipt && <CopyReceiptButton receipt={receipt} compact />}
      </div>

      {/* Plain-English stat strip — hide unpopulated dash-only tiles */}
      <div className="grid grid-cols-1 gap-x-8 gap-y-5 sm:grid-cols-2 lg:grid-cols-4">
        {band && (
          <div className="space-y-1.5 border-t-2 border-ink pt-2">
            <div className="flex items-center justify-between gap-2 text-micro text-ink-mute">
              <span>{band.horizon_days}-day typical swing</span>
              {skewRatio !== null && (
                <span className="font-mono tabular-nums text-ink-dim">
                  Skew {formatNumber(skewRatio, { decimals: 2 })}x
                </span>
              )}
            </div>
            <div className="flex items-baseline justify-between font-mono tabular-nums text-head font-bold">
              <span className="text-negative">{band.expected_downside_pct.toFixed(1)}%</span>
              <span className="text-positive">+{band.expected_upside_pct.toFixed(1)}%</span>
            </div>
            <div className="flex items-center gap-0.5 h-1.5 w-full">
              <div className="flex-1 flex justify-end bg-raised rounded-l-full overflow-hidden h-full">
                <div
                  className="h-full bg-negative"
                  style={{ width: `${(Math.abs(band.expected_downside_pct) / bandMax) * 100}%` }}
                />
              </div>
              <div className="w-0.5 h-2.5 bg-ink-mute" />
              <div className="flex-1 bg-raised rounded-r-full overflow-hidden h-full">
                <div
                  className="h-full bg-positive"
                  style={{ width: `${(Math.abs(band.expected_upside_pct) / bandMax) * 100}%` }}
                />
              </div>
            </div>
            {Array.isArray(band.drivers) && band.drivers.length > 0 && (
              <p className="text-micro text-ink-mute truncate" title={band.drivers.join(', ')}>
                Drivers: {band.drivers.slice(0, 2).map((d) => plainLabel(d)).join(', ')}
              </p>
            )}
          </div>
        )}

        {lean !== null && (
          <div className="space-y-1 border-t-2 border-ink pt-2">
            <div className="flex items-center justify-between gap-2 text-micro text-ink-mute">
              <span>Overall lean</span>
              {leanRecord && leanRecord.status === 'collecting' && (
                <span className="font-mono tabular-nums text-ink-dim">
                  {leanRecord.days_stored}/{leanRecord.days_needed}d
                </span>
              )}
            </div>
            <div className="flex items-center gap-1.5 font-mono tabular-nums text-head font-bold">
              {isBull ? (
                <TrendingUp className="h-4 w-4 text-positive" aria-hidden="true" />
              ) : isBear ? (
                <TrendingDown className="h-4 w-4 text-negative" aria-hidden="true" />
              ) : (
                <Activity className="h-4 w-4 text-ink-dim" aria-hidden="true" />
              )}
              <span className={isBull ? 'text-positive' : isBear ? 'text-negative' : 'text-ink'}>
                {lean.toFixed(0)}/100
              </span>
            </div>
            {leanProgressPct !== null && (
              <div className="h-1 w-full overflow-hidden rounded-full bg-inset" aria-hidden="true">
                <div className="h-full bg-accent" style={{ width: `${leanProgressPct}%` }} />
              </div>
            )}
            <p className="text-micro text-ink-mute">{leanRecordWords(leanRecord)}</p>
          </div>
        )}

        <div className="space-y-1 border-t-2 border-ink pt-2">
          <div className="flex items-center justify-between gap-2 text-micro text-ink-mute">
            <span>Big money vs. price</span>
            {battleground !== null && battleground > 0 && (
              <span className="font-mono tabular-nums text-caution">
                Tug {formatNumber(battleground, { decimals: 0 })}
              </span>
            )}
          </div>
          <div className="text-head font-bold leading-tight text-ink ">
            {plainLabel(sm?.smart_money_regime)}
          </div>
          <div className="text-micro text-ink-dim truncate">
            Options: {plainLabel(sig?.options_skew?.regime)}
          </div>
          {sm?.summary && (
            <p className="text-micro text-ink-mute line-clamp-2" title={sm.summary}>
              {sm.summary}
            </p>
          )}
        </div>

        {squeezeScore !== null && (
          <div className="space-y-1 border-t-2 border-ink pt-2">
            <div className="text-micro text-ink-mute">Short squeeze risk</div>
            <div className="flex items-center justify-between gap-1">
              <span
                className={`font-mono tabular-nums text-head font-bold ${
                  sq?.short_veto_recommended ? 'text-negative' : 'text-ink'
                }`}
              >
                {squeezeScore.toFixed(0)}/100
              </span>
              {sq?.short_veto_recommended && (
                <span className="rounded border border-negative/40 bg-negative/15 px-1.5 py-0.5 text-micro font-mono text-negative">
                  Don&apos;t short
                </span>
              )}
            </div>
          </div>
        )}
      </div>

      {sig?.data_health?.as_of && <SourceDates asOf={sig.data_health.as_of} />}

      {sig?.measured_notes?.map((note) => <p key={note} className="max-w-3xl text-sm text-ink">{note}</p>)}

      {sig?.place_exposure?.map((e) => <PlaceExposureLine key={e.place} e={e} />)}

      {sig?.crowding_13f && <InstitutionCrowding c={sig.crowding_13f} />}

      {/* 90-day Price + Trend Chart */}
      {timeline?.series?.length ? (
        <KalmanPriceChart series={timeline.series} markers={timeline.markers || []} />
      ) : null}

      {/* What stands out + veto gates + risk flags */}
      {(traits.length > 0 || risks.length > 0 || vetoGates.length > 0) && (
        <div className="flex flex-wrap items-center gap-1.5">
          {traits.map((t, i) => (
            <span
              key={i}
              className="bg-inset px-2.5 py-1 text-sm text-ink"
            >
              {t}
            </span>
          ))}
          {vetoGates.map((g, i) => (
            <span
              key={`veto-${i}`}
              className="inline-flex items-center gap-1 rounded-full border border-negative/40 bg-negative/10 px-2.5 py-0.5 text-micro text-negative"
            >
              <AlertTriangle className="h-3 w-3 shrink-0" aria-hidden="true" />
              <span>Veto: {g}</span>
            </span>
          ))}
          {risks.map((r, i) => (
            <span
              key={`risk-${i}`}
              className="inline-flex items-center gap-1 rounded-full border border-caution/40 bg-caution/10 px-2.5 py-0.5 text-micro text-ink"
            >
              <AlertTriangle className="h-3 w-3 text-caution shrink-0" aria-hidden="true" />
              <span>{r}</span>
            </span>
          ))}
        </div>
      )}

      {brief?.watchlist_ripples?.length ? (
        <div className="flex flex-wrap items-center gap-2 border-t border-line pt-2.5 text-micro text-ink-dim">
          <span className="font-mono text-ink-mute">Related stocks, past 5 days</span>
          {brief.watchlist_ripples.map((r) => (
            <Link
              key={r.ticker}
              href={`/stock/${encodeURIComponent(r.ticker)}`}
              className="inline-flex items-center gap-1 rounded border border-line bg-inset px-2 py-0.5 font-mono text-ink hover:border-line-accent hover:text-accent"
            >
              <span>{r.ticker}</span>
              {typeof r.move_pct === 'number' && (
                <span className={r.move_pct >= 0 ? 'text-positive' : 'text-negative'}>
                  {r.move_pct >= 0 ? '+' : ''}
                  {r.move_pct.toFixed(1)}%
                </span>
              )}
            </Link>
          ))}
        </div>
      ) : null}
    </section>
  );
}

export default StockIntelHeader;
