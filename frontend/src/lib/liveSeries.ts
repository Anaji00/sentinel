/**
 * Pure data-hygiene and live-series utilities shared across charts and feeds.
 *
 * `LiveStream` stores WebSocket events newest-first so feeds prepend cleanly.
 * Charts expect oldest-first chronological order; appending newest-first ticks
 * directly to REST bars plotted right tails backwards in time and showed the
 * oldest buffered tick as the current price.
 */

export interface TimedPoint {
  timestamp: string;
  price: number;
  volume?: number | null;
  anomaly_score?: number;
}

function toEpochMs(iso: string | null | undefined): number {
  if (!iso) return Number.NaN;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : Number.NaN;
}

/**
 * Merge newest-first WebSocket ticks onto an oldest-first REST base series.
 *
 * Returns the exact `base` reference (capped to `maxLen`) when no new valid
 * live tick applies, preserving referential identity for memoized chart cards.
 */
export function mergeLiveSeries<T extends TimedPoint>(
  base: readonly T[],
  liveNewestFirst: readonly T[],
  maxLen = 60,
): T[] {
  if (liveNewestFirst.length === 0) {
    return base.length <= maxLen ? (base as T[]) : base.slice(-maxLen);
  }

  const baseLastMs = base.length > 0 ? toEpochMs(base[base.length - 1].timestamp) : Number.NEGATIVE_INFINITY;
  const seen = new Set<string>();
  for (const pt of base) seen.add(pt.timestamp);

  // Reverse so live ticks are processed oldest -> newest.
  const additions: T[] = [];
  for (let i = liveNewestFirst.length - 1; i >= 0; i--) {
    const pt = liveNewestFirst[i];
    if (!pt || !Number.isFinite(pt.price) || pt.price <= 0 || !pt.timestamp) continue;
    if (seen.has(pt.timestamp)) continue;
    const ms = toEpochMs(pt.timestamp);
    if (Number.isFinite(baseLastMs) && Number.isFinite(ms) && ms < baseLastMs) continue;
    seen.add(pt.timestamp);
    additions.push(pt);
  }

  if (additions.length === 0) {
    return base.length <= maxLen ? (base as T[]) : base.slice(-maxLen);
  }

  const merged = [...base, ...additions];
  merged.sort((a, b) => {
    const am = toEpochMs(a.timestamp);
    const bm = toEpochMs(b.timestamp);
    if (Number.isFinite(am) && Number.isFinite(bm)) return am - bm;
    return a.timestamp.localeCompare(b.timestamp);
  });

  return merged.length <= maxLen ? merged : merged.slice(-maxLen);
}

/**
 * Normalize an implied volatility value that may arrive either as a ratio
 * (0.35 = 35%) or already scaled as a percentage (35 = 35%).
 */
export function normalizeIvPct(raw: number | null | undefined): number | null {
  if (raw == null || !Number.isFinite(raw) || raw < 0) return null;
  return raw <= 3.0 ? raw * 100 : raw;
}

const SPAM_DOMAINS = /\b(rainbet\.com|stake\.com\/promo|roobet\.com|bc\.game|free\s+crypto\s+airdrop)\b/i;

/** True when a raw OSINT / Telegram message is obvious casino or promo spam. */
export function isFeedSpam(headline?: string | null, summary?: string | null): boolean {
  return SPAM_DOMAINS.test(`${headline ?? ''} ${summary ?? ''}`);
}

const FEATURE_LABELS: Record<string, string> = {
  cmdty_exposure_21: '21-day commodity exposure',
  cmdty_exposure_63: '63-day commodity exposure',
  ins_npr_182: '6-month insider buying vs. selling',
  ins_npr_90: '90-day insider buying vs. selling',
  ins_cluster_30: '30-day insider cluster activity',
  fil_change: 'Quarterly filing wording change',
  comention_mom_21: '21-day news peer momentum',
  ev_alert_drift_5: '5-day post-alert price drift',
  llm_news_30: '30-day news tone score',
  text_peer_mom_21: '21-day similar-business peer momentum',
  mom_12_1: '12-month price momentum',
  mom_6_1: '6-month price momentum',
  rev_5d: '5-day price pullback',
  vol_21d: '21-day price swings',
  vol_63d: '63-day price swings',
  ivol_63d: '63-day stock-specific volatility',
  amihud_21d: '21-day trading illiquidity',
  short_int_pct: 'short interest % of float',
  ftd_30d_pct: '30-day fails-to-deliver %',
  opt_iv_skew: 'options put-vs-call skew',
  opt_pcr_z: 'unusual put/call volume',
  earn_surp_last: 'latest earnings surprise',
  rev_growth_yoy: 'year-over-year revenue growth',
  fcf_yield: 'free cash flow yield',
  gross_profit_assets: 'gross profitability',
  accruals_ratio: 'earnings quality (accruals)',
  piotroski_f: 'balance-sheet strength score',
  news_sent_5d: '5-day news tone',
  peer_resid_5d: '5-day move vs. peers',
};

const SPACE_FEATURE_RE =
  /\b(comention mom 21|ev alert drift 5|llm news 30|text peer mom 21|fil change)\b/gi;

/**
 * Clean raw internal feature keys, academic citations, and dangling truncated
 * parentheticals inside case-file fact sentences so everyday readers see plain English.
 */
export function humanizeFactText(text: string): string {
  let out = text.replace(/\b([a-z][a-z0-9]*(?:_[a-z0-9]+){1,4})\b/g, (match) => {
    if (FEATURE_LABELS[match]) return FEATURE_LABELS[match];
    // Only rewrite snake_case tokens that look like model feature slugs (include digits or >=2 underscores).
    if (/\d/.test(match) || match.split('_').length >= 3) {
      return match.replace(/_/g, ' ');
    }
    return match;
  });

  out = out.replace(SPACE_FEATURE_RE, (m) => {
    const key = m.toLowerCase().replace(/\s+/g, '_');
    return FEATURE_LABELS[key] ?? m;
  });

  // Strip academic citations like "(Lakonishok & Lee 2001)" or "(Lopez-Lira & Tang)"
  out = out.replace(/\s*\([A-Z][A-Za-z-]+(?:\s*(?:,|&|and)\s*[A-Z][A-Za-z-]+)+(?:\s*,?\s*\d{4})?\)/g, '');

  // Drop dangling unclosed parenthetical citations truncated mid-word by backend length caps,
  // e.g. "(Scherbina & Schl" -> "".
  out = out.replace(/\s*\([^()]{4,}$/, '').trim();
  return out;
}
