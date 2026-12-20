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
  /** Head office from EDGAR (17 Dec 2026): US addresses only; absent until the address has been read. */
  hq?: { city: string | null; state: string | null } | null;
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
  // The wider card, 17 Dec 2026 (absent on cards written before it). Percent fields arrive as percentages.
  operations?: Partial<
    Record<
      | 'rnd_to_revenue'
      | 'sga_to_revenue'
      | 'capex_to_revenue'
      | 'capex_to_depreciation'
      | 'acquisitions_to_revenue'
      | 'asset_turnover'
      | 'gross_profit_to_assets'
      | 'roa'
      | 'receivable_days'
      | 'inventory_days'
      | 'payable_days'
      | 'cash_cycle_days'
      | 'effective_tax_rate'
      | 'interest_rate_on_debt'
      | 'deferred_revenue_growth'
      | 'backlog'
      | 'backlog_growth'
      | 'backlog_years_of_revenue',
      N
    >
  > | null;
  balance_sheet?: Partial<
    Record<
      | 'book_value'
      | 'tangible_book'
      | 'book_per_share'
      | 'price_to_book'
      | 'price_to_tangible_book'
      | 'goodwill_to_assets'
      | 'debt_to_equity'
      | 'liabilities_to_assets'
      | 'cash_to_assets'
      | 'quick_ratio',
      N
    >
  > | null;
  capital_return?: Partial<
    Record<
      | 'dividend_yield'
      | 'net_buyback_yield'
      | 'dividend_per_share'
      | 'payout_ratio'
      | 'returned_to_fcf'
      | 'share_count_change_1y',
      N
    >
  > | null;
  altman_z?: { z: number; zone: AltmanZone } | null;
  beneish_m?: { m: number; warning: boolean } | null;
  bank?: Partial<
    Record<
      | 'nii_to_assets'
      | 'efficiency_ratio'
      | 'loans_to_deposits'
      | 'provision_to_loans'
      | 'equity_to_assets'
      | 'premiums',
      N
    >
  > | null;
  positioning?: {
    short_interest_as_of?: string | null;
    short_shares?: N;
    short_pct_shares?: N;
    days_to_cover?: N;
    short_change_pct?: N;
    short_change_3m_pct?: N;
    borrow_as_of?: string | null;
    borrow_fee_pct?: N;
    borrow_available?: N;
    borrow_plenty?: boolean | null;
    borrow_fee_max_30d?: N;
    short_volume_share_5d?: N;
    short_volume_share_60d?: N;
    fails_30d_shares?: N;
    fails_30d_value?: N;
    fails_30d_pct_shares?: N;
    fails_as_of?: string | null;
    regsho_days_30d?: N;
    regsho_listed?: boolean | null;
  } | null;
  ownership?: {
    institutions_as_of?: string | null;
    institution_holders?: N;
    institution_shares?: N;
    institution_pct_shares?: N;
    institution_holders_change?: N;
    institution_shares_change_pct?: N;
    funds_as_of?: string | null;
    fund_positions?: N;
    fund_pct_shares?: N;
  } | null;
  insiders?: {
    insider_through?: string | null;
    insider_buy_value_1y?: N;
    insider_sell_value_1y?: N;
    insider_buyers_1y?: N;
    insider_sellers_1y?: N;
    insider_net_value_1y?: N;
    planned_sale_notices_90d?: N;
    planned_sale_value_90d?: N;
    planned_sellers_90d?: N;
  } | null;
  earnings_record?: {
    quarters: number;
    beats: number;
    median_surprise_pct: N;
    last_surprise_pct: N;
    last_period: string | null;
    streak: number;
  } | null;
  options?: {
    options_as_of?: string | null;
    implied_vol_pct?: N;
    implied_vol_percentile_1y?: N;
    implied_minus_realized?: N;
    put_call_ratio?: N;
    put_call_ratio_20d?: N;
    skew?: N;
  } | null;
  attention?: {
    page_views_7d?: N;
    page_views_vs_usual?: N;
    posts_7d?: N;
    posts_vs_usual?: N;
    posts_bullish_pct?: N;
    posts_bearish_pct?: N;
    news_7d?: N;
    news_vs_usual?: N;
  } | null;
}

export type AltmanZone = 'distress' | 'grey' | 'safe';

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

/** Altman's zone in plain words. */
export function altmanWord(zone: AltmanZone | null | undefined): string | null {
  if (!zone) return null;
  return zone === 'safe'
    ? 'well clear of the distress line'
    : zone === 'distress'
      ? 'in the zone where failures cluster'
      : 'between the safe and distress lines';
}

/** Beneish's reading in plain words: a warning is a prompt to read the accounts, not a finding. */
export function beneishWord(warning: boolean | null | undefined): string | null {
  if (warning == null) return null;
  return warning
    ? 'above the published warning line; worth reading the accounts'
    : 'below the published warning line';
}

/** A ratio against usual, in words: 1.0 is usual. */
export function usualWord(r: N | undefined): string | null {
  if (!ok(r)) return null;
  if (r >= 1.5) return `${r.toFixed(1)}× its usual`;
  if (r <= 0.67) return `${r.toFixed(1)}× its usual, quieter`;
  return 'about usual';
}

/** Earnings run as words: "3 beats in a row" or "2 misses in a row". */
export function streakWord(s: number | null | undefined): string | null {
  if (s == null || s === 0) return null;
  const n = Math.abs(s);
  return `${n} ${s > 0 ? (n === 1 ? 'beat' : 'beats') : n === 1 ? 'miss' : 'misses'} in a row`;
}

/** A large count in short form: 1.2B, 340M, 12K; whole numbers below a thousand. */
export function shortCount(v: N | undefined): string | null {
  if (!ok(v)) return null;
  const a = Math.abs(v);
  const [d, unit] = a >= 1e9 ? [1e9, 'B'] : a >= 1e6 ? [1e6, 'M'] : a >= 1e3 ? [1e3, 'K'] : [1, ''];
  return `${(v / d).toFixed(unit ? 1 : 0)}${unit}`;
}

/** "Head office: Santa Clara, CA", or null when no US address is known. */
export function hqWords(hq: Numbers['hq']): string | null {
  if (!hq?.state) return null;
  return `Head office: ${hq.city ? `${hq.city}, ` : ''}${hq.state}`;
}
