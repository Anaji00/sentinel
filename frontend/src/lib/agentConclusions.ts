/** Plain sentences for the stored analyst documents on AI Analysts. Each returns null when the stored shape is not the one expected. */

import { formatNumber } from './format';

const record = (v: unknown): Record<string, unknown> | null => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : null);
const text = (v: unknown): string | null => (typeof v === 'string' && v.trim() && v !== 'Unclassified' ? v.trim() : null);
const count = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);
const whole = (n: number): string => formatNumber(n, { decimals: 0 });
const strings = (v: unknown): string[] => (Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string' && x.trim() !== '') : []);

export interface RatesView {
  summary: string;
  facts: string[];
  hedging: string[];
}

export function ratesView(value: unknown): RatesView | null {
  const r = record(value);
  const summary = r && text(r.regime_summary);
  if (!r || !summary) return null;
  const facts: string[] = [];
  const curve = text(r.curve_state);
  if (curve) facts.push(`Curve: ${curve.toLowerCase()}`);
  const risk = text(r.macro_risk_level);
  if (risk) facts.push(`Risk level: ${risk.toLowerCase()}`);
  const real = count(r.tips_yield);
  if (real != null) facts.push(`10-year rate after inflation: ${real.toFixed(2)}%`);
  return { summary, facts, hedging: strings(r.recommended_hedging) };
}

export interface BackfillView {
  line: string;
  problems: string[];
  caveats: string[];
}

export function backfillView(value: unknown): BackfillView | null {
  const r = record(value);
  const bars = r && count(r.bars_written);
  const asked = r && count(r.requested_tickers);
  const got = r && count(r.tickers_with_data);
  if (!r || bars == null || asked == null || got == null) return null;
  const days = count(r.lookback_days);
  return {
    line: `Loaded ${whole(bars)} price bars for ${whole(got)} of ${whole(asked)} stocks${days == null ? '' : `, covering ${whole(days)} days`}.`,
    problems: strings(r.errors),
    caveats: strings(r.caveats).map((c) => `${c[0].toUpperCase()}${c.slice(1)}.`),
  };
}
