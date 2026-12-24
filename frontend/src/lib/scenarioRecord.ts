/**
 * What became of a scenario's predictions (GET /scenarios/{id}/record). Each prediction stands by itself: no total, hit rate or
 * "confirmed" label is shown until a person has read 60 of them against their sentences.
 */

import { formatPercent } from './format';

export interface ScenarioPrediction {
  n: number;
  side: 'supports' | 'against';
  ticker: string | null;
  text: string;
  measure?: string | null;
  sessions?: number | null;
  status: 'open' | 'met' | 'not_met' | 'no_data' | 'unmeasurable';
  reason?: string | null;
  decided_on?: string | null;
  chance?: { share: number; windows: number; basis?: string | null } | null;
}
export interface ScenarioRecordResponse {
  scenario_id: string;
  hypotheses?: { index: number; label: string | null; predictions?: ScenarioPrediction[] | null }[] | null;
  evidence?: { statements?: { part: string; text: string; status: string; missing?: string[] | null }[] | null } | null;
  later_alerts?: { correlation_id: string; rule_name: string; detected_at: string }[] | null;
  notes?: string[] | null;
}

const STATUS: Record<ScenarioPrediction['status'], string> = {
  open: 'Still open',
  met: 'This happened',
  not_met: 'This did not happen',
  no_data: 'No price data to check it',
  unmeasurable: 'Cannot be measured',
};

export function statusWords(p: ScenarioPrediction): string {
  const why = p.reason && (p.status === 'no_data' || p.status === 'unmeasurable') ? `: ${p.reason}` : '';
  return `${STATUS[p.status] ?? 'Status not known'}${why}${p.decided_on ? `, settled ${p.decided_on}` : ''}`;
}

/** How common the move is for this stock anyway. Not a forecast. */
export function chanceWords(p: ScenarioPrediction): string {
  if (!p.chance) return 'How often this happens anyway: not measured.';
  const over = p.sessions ? ` over ${p.sessions} session${p.sessions === 1 ? '' : 's'}` : '';
  return `${p.ticker ?? 'This stock'} made this move${over} in ${formatPercent(p.chance.share, { from: 'ratio', decimals: 0 })} of ${p.chance.windows} windows in the past year. Not a forecast.`;
}

const UNSOURCED: Record<string, string> = { unsupported: 'Not found in the evidence', projected: 'A projection, not evidence' };

/** The statements a reader should not take as sourced. */
export function unsourced(r: ScenarioRecordResponse): { text: string; why: string }[] {
  return (r.evidence?.statements ?? []).filter((s) => s.status in UNSOURCED).map((s) => ({ text: s.text, why: UNSOURCED[s.status] }));
}
