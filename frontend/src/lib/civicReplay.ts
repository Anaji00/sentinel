/**
 * The replay on Watchlight: the last weeks of the surveillance feed (findings, court cases, contracts, new portals) played back
 * day by day on the map. Only the state is known for most items, so each pin sits near the middle of its state, nudged by a
 * fixed amount so pins in one state do not stack. Items with no state are counted but not drawn.
 */

import { STATE_CENTRES } from './usStates';

export interface ReplayItem {
  kind: string;
  at: string | null;
  state: string | null;
  title: string;
}

export interface ReplayDay {
  /** The calendar day, `YYYY-MM-DD`. */
  day: string;
  items: ReplayItem[];
}

export interface Pin {
  kind: string;
  title: string;
  state: string;
  day: string;
  lat: number;
  lon: number;
  /** True on the day being shown, so the newest pins can pulse. */
  fresh: boolean;
}

const DAY_MS = 86_400_000;
const MAX_DAYS = 120;

const isDay = (s: string | null | undefined): s is string => !!s && /^\d{4}-\d{2}-\d{2}/.test(s);

/** Every calendar day from the first item to the last, oldest first, with the days that had nothing kept as empty. */
export function replayDays(items: ReplayItem[]): ReplayDay[] {
  const dated = items.filter((i) => isDay(i.at));
  if (dated.length === 0) return [];
  const byDay = new Map<string, ReplayItem[]>();
  for (const it of dated) {
    const d = (it.at as string).slice(0, 10);
    byDay.set(d, [...(byDay.get(d) ?? []), it]);
  }
  const keys = [...byDay.keys()].sort();
  const start = Date.parse(`${keys[0]}T00:00:00Z`);
  const end = Date.parse(`${keys[keys.length - 1]}T00:00:00Z`);
  const out: ReplayDay[] = [];
  for (let t = start; t <= end && out.length < MAX_DAYS; t += DAY_MS) {
    const day = new Date(t).toISOString().slice(0, 10);
    out.push({ day, items: byDay.get(day) ?? [] });
  }
  return out;
}

/** A small repeatable number from text, so a pin always lands in the same spot. */
function nudge(text: string): [number, number] {
  let h = 2166136261;
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 16777619);
  const a = ((h >>> 0) % 1000) / 1000;
  const b = (((h >>> 0) >>> 10) % 1000) / 1000;
  return [(a - 0.5) * 2.4, (b - 0.5) * 3.2];
}

/** The pins for every item up to and including day `index`, and how many items had no state to place them. */
export function pinsUpTo(days: ReplayDay[], index: number): { pins: Pin[]; unplaced: number } {
  const pins: Pin[] = [];
  let unplaced = 0;
  const last = Math.min(index, days.length - 1);
  for (let i = 0; i <= last; i++) {
    for (const it of days[i].items) {
      const centre = it.state ? STATE_CENTRES[it.state.toUpperCase()] : undefined;
      if (!centre) {
        unplaced += 1;
        continue;
      }
      const [dy, dx] = nudge(`${it.kind}|${it.title}`);
      pins.push({ kind: it.kind, title: it.title, state: it.state as string, day: days[i].day, lat: centre[0] + dy, lon: centre[1] + dx, fresh: i === last });
    }
  }
  return { pins, unplaced };
}

/** "3 new on this day: 2 legal findings, 1 court case", from kind counts and a label for each kind. Empty days say so. */
export function dayCaption(day: ReplayDay | undefined, label: (kind: string) => string): string {
  if (!day) return '';
  if (day.items.length === 0) return 'Nothing new this day.';
  const counts = new Map<string, number>();
  for (const it of day.items) counts.set(it.kind, (counts.get(it.kind) ?? 0) + 1);
  const noun = (k: string, n: number): string => {
    const w = label(k).toLowerCase();
    return n > 1 && !/(news|lobbying|s)$/.test(w) ? `${w}s` : w;
  };
  const parts = [...counts.entries()].sort((a, b) => b[1] - a[1]).map(([k, n]) => `${n} ${noun(k, n)}`);
  return `${day.items.length} new: ${parts.join(', ')}.`;
}
