/**
 * Shape and pure helpers for /stocks/{ticker}/numbers. Percent fields arrive as percentages and scores as percentiles (100 best);
 * every field may be null, which is shown as a dash and never as zero. Description, not a call.
 */

type N = number | null;

export interface Numbers {
  ticker: string;
  available: boolean;
  note?: string | null;
  as_of?: string | null;
  period_end?: string | null;
  sector?: string | null;
  updated_at?: string | null;
  debt_as_of?: string | null;
  business?: Record<
    | 'revenue'
    | 'net_income'
    | 'ebitda'
    | 'fcf'
    | 'debt'
    | 'net_debt'
    | 'eps'
    | 'gross_margin'
    | 'operating_margin'
    | 'net_margin'
    | 'fcf_margin'
    | 'sbc_to_revenue'
    | 'roe'
    | 'roic'
    | 'net_debt_to_ebitda'
    | 'interest_coverage'
    | 'current_ratio'
    | 'accruals_to_assets'
    | 'payout',
    N
  >;
  valuation?: Record<
    | 'market_cap'
    | 'ev'
    | 'pe'
    | 'ev_ebitda'
    | 'ev_sales'
    | 'p_fcf'
    | 'fcf_yield'
    | 'earnings_yield'
    | 'shareholder_yield',
    N
  >;
  growth?: Record<'revenue_growth' | 'eps_growth' | 'fcf_growth', N>;
  against_own_past?: Partial<
    Record<
      'pe' | 'ev_ebitda' | 'ev_sales' | 'p_fcf',
      { percentile: N; median: N; points: N } | null
    >
  >;
  f_score?: { score: N; of: N; tests: Record<string, boolean | null> } | null;
  price?: {
    close: N;
    day: string | null;
    vs_sma20: N;
    vs_sma50: N;
    vs_sma200: N;
    trend: 'up' | 'down' | 'mixed' | null;
    last_cross: { day: string; kind: 'golden' | 'death' } | null;
    ret_1m: N;
    ret_3m: N;
    ret_6m: N;
    ret_12_1: N;
    from_52w_high: N;
    from_52w_low: N;
    rsi14: N;
    atr_pct: N;
    vol_3m: N;
    beta_1y: N;
    rel_spy_3m: N;
    volume_vs_50d: N;
  } | null;
  estimates?: { report_date: string | null; eps_estimate: N; change_30d: N; change_90d: N } | null;
  score?: Partial<Record<ScoreKey, N>> | null;
  sector_score?: Partial<Record<ScoreKey, N>> | null;
  sector_medians?: ({ members: N } & Partial<Record<string, N>>) | null;
}

export type ScoreKey = 'value' | 'growth' | 'quality' | 'balance_sheet' | 'momentum';

export const SCORE_PARTS: { key: ScoreKey; label: string }[] = [
  { key: 'value', label: 'Value' },
  { key: 'growth', label: 'Growth' },
  { key: 'quality', label: 'Quality' },
  { key: 'balance_sheet', label: 'Balance sheet' },
  { key: 'momentum', label: 'Momentum' },
];

/** Plain words for the Piotroski test names the job sends; an unknown name is shown with underscores removed. */
export const F_TEST_WORD: Record<string, string> = {
  positive_return_on_assets: 'Profitable on its assets',
  positive_operating_cash: 'Cash from operations positive',
  return_on_assets_rising: 'Return on assets rising',
  cash_above_earnings: 'Cash earnings above reported earnings',
  leverage_falling: 'Long-term debt falling against assets',
  current_ratio_rising: 'Current ratio rising',
  no_new_shares: 'No new shares issued',
  gross_margin_rising: 'Gross margin rising',
  asset_turnover_rising: 'Asset turnover rising',
};
export const fTestWord = (name: string): string => F_TEST_WORD[name] ?? name.replace(/_/g, ' ');

const ok = (v: N | undefined): v is number => v != null && Number.isFinite(v);

/** Tone for a percentile score: the top third green, the bottom third red, otherwise neutral; null stays neutral. */
export function scoreTone(p: N | undefined): 'positive' | 'negative' | 'neutral' {
  if (!ok(p)) return 'neutral';
  return p >= 67 ? 'positive' : p <= 33 ? 'negative' : 'neutral';
}

/** Where a valuation multiple sits in the company's own past, in words; cheap is low. */
export function ownPastWord(p: N | undefined): string | null {
  if (!ok(p)) return null;
  if (p <= 20) return 'cheap for this company';
  if (p >= 80) return 'expensive for this company';
  return 'about its usual';
}

/** RSI in everyday words, using the common 30/70 lines. */
export function rsiWord(r: N | undefined): string | null {
  if (!ok(r)) return null;
  return r >= 70 ? 'stretched upward' : r <= 30 ? 'sold hard' : 'neither stretched nor sold hard';
}

/** The last 50/200-day crossing as a sentence, or null when there was none. */
export function crossLine(
  c: { day: string; kind: 'golden' | 'death' } | null | undefined,
): string | null {
  if (!c) return null;
  return c.kind === 'golden'
    ? `50-day average crossed above the 200-day on ${c.day}`
    : `50-day average crossed below the 200-day on ${c.day}`;
}

/** Signed tone for a change: up green, down red, zero or unknown neutral. */
export const signTone = (v: N | undefined): string =>
  !ok(v) || v === 0 ? 'text-ink-dim' : v > 0 ? 'text-positive' : 'text-negative';

/** Tests passed and the total, counting only tests with a known answer. */
export function fTally(f: Numbers['f_score']): { passed: number; known: number } {
  const vals = Object.values(f?.tests ?? {});
  return {
    passed: vals.filter((v) => v === true).length,
    known: vals.filter((v) => v != null).length,
  };
}

/** " (as of 2025-12-31)" when debt is read from a balance sheet older than the latest filing period; empty otherwise. */
export function debtDate(n: Pick<Numbers, 'debt_as_of' | 'period_end'>): string {
  return n.debt_as_of && n.period_end && n.debt_as_of < n.period_end
    ? ` (as of ${n.debt_as_of})`
    : '';
}

/** A debt figure's label with its balance-sheet date, added only when the figure itself is known. */
export function datedLabel(
  label: string,
  value: number | null | undefined,
  n: Pick<Numbers, 'debt_as_of' | 'period_end'>,
): string {
  return value != null ? `${label}${debtDate(n)}` : label;
}
