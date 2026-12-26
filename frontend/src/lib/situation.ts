/**
 * What a page may say about disruptions and market calm.
 *
 * `/intel/situation-room` answers CALM and zero crises when its inputs are missing, and the pages did the same when the
 * request itself failed. Calm is a claim that somebody looked, so it is made only when the answer arrived and the gateway
 * lists nothing it could not read. A warning needs no such check: whatever raised it was read.
 */

import { failedWithout } from './dataHealth';
import { formatNumber } from './format';
import type { Verdict } from './places';

/** A sensitive water that is not open, with the verdict of its own page under /places. */
export interface PlaceNow {
  key: string;
  name: string;
  verdict: Verdict;
  headline: string;
  /** Share of normal traffic. Null when no fresh count could be read. */
  level: number | null;
  attacks_7d: number | null;
  /** The newest day in the count `level` rests on. Absent from an older gateway. */
  counted_to?: string | null;
}

export interface SituationSnapshot {
  executive_digest?: { threat_posture?: string; active_crisis_count?: number };
  macro_regime?: { regime?: string; stress_score?: number };
  /** Inputs behind the calm claim that are missing or out of date, in plain words. Absent from an older gateway. */
  not_read?: string[];
  /** Unread as well, but nothing the calm claim rests on. */
  also_not_read?: string[];
  places?: PlaceNow[];
  /** The newest day ships were counted, as YYYY-MM-DD. */
  ship_traffic_to?: string | null;
}

export interface SituationView {
  state: 'loading' | 'failed' | 'partial' | 'read';
  /** Null when nobody can say. */
  posture: string | null;
  crises: number | null;
  regime: string | null;
  notRead: string[];
  /** Least traffic first. */
  places: PlaceNow[];
  shipsTo: string | null;
}

const VOLATILITY = 'market volatility';

export function readSituation(data: SituationSnapshot | undefined, error: unknown): SituationView {
  const digest = data?.executive_digest;
  if (!data || !digest) {
    const state = data || failedWithout(error, data) ? 'failed' : 'loading';
    return { state, posture: null, crises: null, regime: null, notRead: [], places: [], shipsTo: null };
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
    notRead: [...notRead, ...(data.also_not_read ?? [])],
    places: [...(data.places ?? [])].sort((a, b) => (a.level ?? 9) - (b.level ?? 9)),
    shipsTo: data.ship_traffic_to ?? null,
  };
}

const dayMonth = (day: string) => new Date(`${day}T00:00:00Z`).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC' });
const share = (level: number) => `${formatNumber(level * 100, { decimals: 0 })}%`;

function placeLine(p: PlaceNow): string | null {
  if (p.attacks_7d && (p.level === null || p.level >= 0.7)) return `${p.name}: ${p.attacks_7d} attack${p.attacks_7d === 1 ? '' : 's'} on ships this week`;
  return p.level === null ? null : `${p.name} at ${share(p.level)} of normal ship traffic`;
}

/** Zero is worded as what was checked, not as open sea lanes: the check looks for known crisis patterns. */
export function disruptionLine(v: SituationView): string {
  if (v.crises) return `${v.crises} active disruption${v.crises === 1 ? '' : 's'} right now`;
  if (v.state === 'loading') return 'Checking for disruptions…';
  if (v.state === 'failed') return 'Disruptions could not be checked';
  const worst = v.places.map(placeLine).find(Boolean);
  if (worst) return worst;
  if (v.crises === 0) return 'No crisis pattern found right now';
  return 'No crisis pattern found in the sources that answered';
}

/** Every water that is not open, and the last day ships were counted: the counts are published about a week late. */
export function trafficLine(v: SituationView): string | null {
  const counted = v.places.filter((p) => p.level !== null);
  if (!v.shipsTo) return null;
  // Each water is counted by its own source, so one date for all of them would claim fresher counts than there are.
  if (counted.length && counted.every((p) => p.counted_to) && new Set(counted.map((p) => p.counted_to)).size > 1) {
    return `Ship traffic against normal: ${counted.map((p) => `${p.name} ${share(p.level ?? 0)} (counted to ${dayMonth(p.counted_to ?? '')})`).join(', ')}.`;
  }
  const levels = counted.map((p) => `${p.name} ${share(p.level ?? 0)}`);
  const to = dayMonth(counted[0]?.counted_to ?? v.shipsTo);
  return levels.length ? `Ship traffic against normal: ${levels.join(', ')}. Ships counted to ${to}.` : `Ships counted to ${to}.`;
}

/** What "no crisis" rests on when none of a list's names is caught by a crisis pattern. */
export function noOverlapLines(names: number, places: PlaceNow[], notRead: string[] | undefined): string[] {
  const lines = [`None of the crisis patterns we check is active for ${names === 1 ? 'this stock' : `these ${names} stocks`}.`];
  const low = places.filter((p) => p.level !== null && p.level < 0.7).sort((a, b) => (a.level ?? 9) - (b.level ?? 9));
  if (low.length) {
    lines.push(`${low.map(placeLine).join('; ')}. The check compares ship traffic with the last 30 days only, so it can miss a strait that emptied before that.`);
  }
  // An older gateway does not say what it read.
  if (notRead === undefined) lines.push('Whether every source was read is not known.');
  else if (notRead.length) lines.push(`Not read: ${notRead.join(', ')}.`);
  return lines;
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
