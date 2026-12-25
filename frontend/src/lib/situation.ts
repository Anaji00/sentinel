/**
 * What a page may say about disruptions and market calm.
 *
 * `/intel/situation-room` answers CALM and zero crises when its inputs are missing, and the pages did the same when the
 * request itself failed. Calm is a claim that somebody looked, so it is made only when the answer arrived and the gateway
 * lists nothing it could not read. A warning needs no such check: whatever raised it was read.
 */

import { failedWithout } from './dataHealth';

export interface SituationSnapshot {
  executive_digest?: { threat_posture?: string; active_crisis_count?: number };
  macro_regime?: { regime?: string; stress_score?: number };
  /** Inputs behind the calm claim that are missing or out of date, in plain words. Absent from an older gateway. */
  not_read?: string[];
}

export interface SituationView {
  state: 'loading' | 'failed' | 'partial' | 'read';
  /** Null when nobody can say. */
  posture: string | null;
  crises: number | null;
  regime: string | null;
  notRead: string[];
}

const VOLATILITY = 'market volatility';

export function readSituation(data: SituationSnapshot | undefined, error: unknown): SituationView {
  const digest = data?.executive_digest;
  if (!data || !digest) {
    const state = data || failedWithout(error, data) ? 'failed' : 'loading';
    return { state, posture: null, crises: null, regime: null, notRead: [] };
  }
  const notRead = data.not_read ?? [];
  const checked = data.not_read !== undefined && notRead.length === 0;
  const posture = digest.threat_posture ?? null;
  const crises = digest.active_crisis_count ?? null;
  const regime = data.macro_regime?.regime ?? null;
  // The gateway falls back to this regime when it has no volatility reading.
  const regimeRead = data.not_read !== undefined && !notRead.includes(VOLATILITY);
  return {
    state: checked ? 'read' : 'partial',
    posture: posture === 'CALM' && !checked ? null : posture,
    crises: crises === 0 && !checked ? null : crises,
    regime: regime === 'risk_on_expansion' && !regimeRead ? null : regime,
    notRead,
  };
}

/** Zero is worded as what was checked, not as open sea lanes: the check looks for known crisis patterns. */
export function disruptionLine(v: SituationView): string {
  if (v.crises) return `${v.crises} active disruption${v.crises === 1 ? '' : 's'} right now`;
  if (v.state === 'loading') return 'Checking for disruptions…';
  if (v.state === 'failed') return 'Disruptions could not be checked';
  if (v.crises === 0) return 'No crisis pattern found right now';
  return 'No crisis pattern found in the sources that answered';
}

export function notReadLine(v: SituationView): string | null {
  return v.notRead.length ? `Not read: ${v.notRead.join(', ')}.` : null;
}

export function postureLabel(v: SituationView): string {
  if (v.posture) return v.posture;
  return v.state === 'loading' ? 'CHECKING' : 'NOT READ';
}

const POSTURE_TONE: Record<string, string> = {
  CRITICAL: 'border-negative/50 bg-negative/15 text-negative',
  ELEVATED: 'border-caution/50 bg-caution/15 text-caution',
  GUARDED: 'border-info/50 bg-info/15 text-info',
  CALM: 'border-positive/40 bg-positive/10 text-positive',
};

export function postureTone(v: SituationView): string {
  return (v.posture && POSTURE_TONE[v.posture]) || 'border-line bg-inset text-ink-dim';
}

/** Why an events list is empty. Quiet is claimed only when every source answered and the live feed is connected. */
export function emptyEventsWords(s: { waiting: number; failed: number; sources: number; connected: boolean; narrowed: boolean }): string {
  if (s.failed > 0 && s.failed === s.sources) return 'Events could not be loaded. This does not mean nothing happened.';
  if (s.waiting > 0) return 'Loading events…';
  if (s.failed > 0) return 'Some event sources could not be loaded, and the others have nothing to show.';
  if (s.narrowed) return 'No events match this time window and these filters.';
  if (!s.connected) return 'No stored events in this window, and the live feed is not connected.';
  return 'No events in this window. The live feed is connected and quiet.';
}
