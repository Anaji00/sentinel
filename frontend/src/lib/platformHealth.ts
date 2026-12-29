/** Types and plain wording for the platform-health feeds under /health: data sources, mechanisms, memory, response times, alert rule families and the weekly checks. */

import { formatNumber, formatPercent } from './format';

export interface SourceRow {
  source: string;
  type?: string;
  status: string;
  why?: string;
  reason?: string;
  last_24h?: number;
  hours_since?: number | null;
}
export interface SourceReport {
  generated_at: string | null;
  counts: Record<string, number>;
  sources: SourceRow[];
}

export interface Mechanism {
  mechanism: string;
  describes: string;
  times: number;
  silent_seconds: number | null;
  never: boolean;
}
export interface Mechanisms {
  declared: number;
  never_fired: number;
  mechanisms: Mechanism[];
}

export interface Memory {
  used_mb: number;
  max_mb: number | null;
  used_share: number | null;
  evicted_since_baseline: number | null;
  alarms: string[];
}

export interface RouteTime {
  route: string;
  requests: number;
  mean_ms?: number;
  p50_ms: number;
  p95_ms: number;
  max_ms?: number;
  slow: number;
  errors: number;
}
export interface Latency {
  slow_ms: number;
  window: number;
  routes: RouteTime[];
}

export interface Family {
  family: string;
  correlations: number;
  share: number | null;
  tier1: number;
  tier2: number;
  tier3: number;
  rules: number;
  /** On today's list of rules graded as not preceding bigger moves; null when the grades could not be read (N16, 17 Dec 2026). */
  graded_noise?: boolean | null;
  /** Its stored alerts that carry the graded_noise tag (alerts written from 17 Dec 2026 on). */
  noise_tagged?: number;
}
export interface Funnel {
  days: number;
  total: number;
  graded_noise?: { families: number; correlations: number; share: number | null; tagged: number } | null;
  families: Family[];
}

/** One line on how much of the period came from rules graded as noise, or null when the grades were not readable. */
export function noiseLine(f: Funnel): string | null {
  const g = f.graded_noise;
  if (!g || f.total === 0) return null;
  const pct = formatPercent(g.share, { from: 'ratio', decimals: 1, fallback: 'n/a' });
  return `${formatNumber(g.correlations, { decimals: 0 })} of ${formatNumber(f.total, { decimals: 0 })} (${pct}) came from ${g.families} ${g.families === 1 ? 'family' : 'families'} graded as not preceding bigger moves; those are held at the Alert tier or below.`;
}

export interface ModelChecks {
  alert_move: {
    generated_at: string | null;
    alerts: number;
    weeks: number;
    validated: boolean;
    mean_ic: number | null;
    baseline_ic: number | null;
    t: number | null;
    reason: string | null;
  } | null;
  extraction: {
    generated_at: string;
    auditor: string;
    checks: { key: string; label: string; n: number; agree: number | null; kappa: number | null }[];
  } | null;
  geopolitical: GeoRisk | null;
  unreadable: string[];
}
export interface GeoRisk {
  as_of: string;
  ma7: number;
  year_mean: number;
  z: number | null;
  elevated: boolean;
}

export interface RulePlaceboRow {
  rule_id: string;
  rule_name: string;
  days: number;
  triggers: number;
  matched: number;
  matched_placebo: number;
  matched_both: number;
  real_rate: number | null;
  placebo_rate: number | null;
  lift: number | null;
}

export interface RulePlaceboReport {
  days: number;
  rules: RulePlaceboRow[];
  rarity: {
    total_checked: number;
    rare_count: number;
    median_weeks_checked: number | null;
    warming_up_until: string;
    warming_up: boolean;
  };
  unavailable: string[];
}

const TROUBLE = ['refused', 'silent', 'thin'];

/** The sources needing a look: refused first, then silent, then thin, each in the order the report gave them. */
export function troubled(report: SourceReport): SourceRow[] {
  return report.sources.filter((s) => TROUBLE.includes(s.status)).sort((a, b) => TROUBLE.indexOf(a.status) - TROUBLE.indexOf(b.status));
}

/** Sources and jobs switched off on purpose, kept in view with the reason. */
export const retiredSources = (report: SourceReport): SourceRow[] => report.sources.filter((s) => s.status === 'retired');

export function sourceSummary(report: SourceReport): string {
  if (!report.generated_at && report.sources.length === 0) return 'The source check has not written a report yet.';
  const c = report.counts;
  const parts = ['ok', ...TROUBLE, 'retired'].filter((k) => c[k]).map((k) => `${c[k]} ${k}`);
  return parts.length ? parts.join(', ') : 'No sources listed.';
}

export const sourceName = (s: SourceRow): string => (s.type ? `${s.source} (${s.type.replace(/_/g, ' ')})` : s.source);

export const sourceWhy = (s: SourceRow): string => s.why ?? s.reason ?? 'No reason recorded.';

export function toneFor(status: string): string {
  return status === 'refused' || status === 'silent' ? 'text-negative' : status === 'thin' ? 'text-caution' : 'text-ink-mute';
}

export function ago(seconds: number | null): string {
  if (seconds == null) return 'never';
  if (seconds < 3600) return `${Math.max(1, Math.round(seconds / 60))} min ago`;
  if (seconds < 172_800) return `${Math.round(seconds / 3600)} h ago`;
  return `${Math.round(seconds / 86_400)} days ago`;
}

export function memoryLine(m: Memory): string {
  const size = m.max_mb == null ? `${m.used_mb} MB used, no limit set` : `${m.used_mb} of ${m.max_mb} MB used (${Math.round((m.used_share ?? 0) * 100)}%)`;
  const lost = m.evicted_since_baseline == null ? 'dropped keys not yet counted' : `${m.evicted_since_baseline} keys dropped in about the last day`;
  return `${size}; ${lost}.`;
}

export function milliseconds(ms: number): string {
  return ms >= 1000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.round(ms)} ms`;
}

const percent = (x: number | null): string => (x == null ? 'n/a' : `${Math.round(x * 100)}%`);

export function agreementLine(c: { n: number; agree: number | null }): string {
  return c.n === 0 ? 'nothing sampled' : `the second model agreed on ${percent(c.agree)} of ${c.n} samples`;
}

export function alertMoveLine(m: NonNullable<ModelChecks['alert_move']>): string {
  const verdict = m.validated ? 'Passed its check.' : 'Has not passed its check, so nothing uses its predictions.';
  if (m.mean_ic == null) return `${verdict} ${m.reason ? `${m.reason[0].toUpperCase()}${m.reason.slice(1)}.` : ''}`.trim();
  return `${verdict} Over ${m.weeks} test weeks and ${formatNumber(m.alerts, { decimals: 0 })} alerts its ranking score was ${m.mean_ic.toFixed(3)}${
    m.baseline_ic == null ? '' : `, against ${m.baseline_ic.toFixed(3)} for the simple baseline`
  } (0 is no skill).`;
}

export function geoLine(g: GeoRisk): string {
  const where = g.elevated ? 'well above' : g.ma7 > g.year_mean ? 'above' : g.ma7 < g.year_mean ? 'below' : 'at';
  return `Newspaper-based geopolitical risk averaged ${g.ma7.toFixed(0)} over the 7 days to ${g.as_of}, ${where} its one-year average of ${g.year_mean.toFixed(0)}.`;
}
