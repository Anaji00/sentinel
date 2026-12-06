/** Places, ships and aircraft the analysts flagged, and the country and chokepoint risk index, both from /agents/swarm. */

export interface SituationalSignal {
  entity_id: string;
  display_name?: string;
  entity_kind?: string;
  contributing_agents?: number;
  admiralty_grade?: string | null;
  summary?: string;
  updated_at?: string;
}

export interface RiskScore {
  key: string;
  name: string;
  kind: string;
  composite_score: number;
  tier: string;
  pillars: Record<string, number>;
  active_corroborating_feeds: string[];
}

export interface Situational {
  situational_consensus?: SituationalSignal[];
  country_risk?: { generated_at?: string; items?: RiskScore[] } | null;
}

/** One analyst is a lead; only two or more are described as several. */
export const reportedBy = (n: number | undefined): string =>
  !n ? 'no analyst count recorded' : n === 1 ? 'one analyst: a lead, not agreement' : `${n} analysts`;

export const kindWords = (kind: string | undefined): string => (kind ?? 'physical entity').replace(/_/g, ' ');

const PILLARS: Record<string, string> = {
  conflict_deadliness_diffusion: 'Conflict',
  maritime_disruption: 'Shipping',
  aviation_disruption: 'Flights',
  infra_thermal_stress: 'Fires at infrastructure',
  sanctions_activity: 'Sanctions',
  prediction_market_pricing: 'Betting markets',
};

export function pillarRows(pillars: Record<string, number> | undefined): { key: string; label: string; value: number }[] {
  return Object.entries(pillars ?? {})
    .filter(([, v]) => Number.isFinite(v))
    .map(([key, v]) => ({ key, label: PILLARS[key] ?? key.replace(/_/g, ' '), value: Math.min(100, Math.max(0, v)) }));
}

export const riskOrder = (items: readonly RiskScore[]): RiskScore[] => [...items].sort((a, b) => b.composite_score - a.composite_score);

export const feedWords = (feeds: readonly string[] | undefined): string =>
  feeds && feeds.length ? `Backed by ${feeds.map((f) => f.replace(/_/g, ' ')).join(', ')}` : 'No physical feed backs it up';
