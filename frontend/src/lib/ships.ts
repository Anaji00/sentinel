/**
 * Ships seen by satellite, ships that reported a name, and what marks them: the shapes of /ships
 * (services/api_gateway/routes/ships.py) and the words a viewer reads for them.
 */

import { formatNumber } from './format';

export type MarkKind = 'sanctioned' | 'listed_elsewhere' | 'attacked' | 'identity_conflict' | 'went_quiet' | 'gulf_regular';

export interface ShipMark {
  mark: MarkKind;
  why: string;
  source: string;
  url: string | null;
  since: string;
}

export interface Ship {
  ship_key: string;
  name: string | null;
  imo: string | null;
  mmsi: string | null;
  vessel_type: string | null;
  flag: string | null;
  length_m: number | null;
  destination: string | null;
  lat: number | null;
  lon: number | null;
  speed_kn: number | null;
  course_deg: number | null;
  first_seen: string | null;
  last_seen: string | null;
  source: string | null;
  marks: ShipMark[];
}

export interface ShipContact {
  label: string;
  area: string;
  source: 'photo' | 'radar';
  seen_at: string;
  lat: number;
  lon: number;
  length_m: number;
  width_m: number;
  axis_deg: number | null;
  heading_deg: number | null;
  fast_craft: boolean;
  fixed: boolean;
  sightings: number;
  verdict: 'one' | 'shortlist' | 'unknown';
  ship: Ship | null;
  candidates: { ship_key: string; name: string | null; distance_m: number; score: number }[];
}

export interface SatellitePass {
  scene: string;
  area: string;
  source: 'photo' | 'radar';
  status: string;
  seen_at: string | null;
  searched: number | null;
  hulls: number | null;
  large_hulls: number | null;
  fixed_hulls: number | null;
  named: number | null;
  reporting: number | null;
  gap: number | null;
  note: string | null;
}

export interface ShipArea {
  key: string;
  name: string;
  /** south, west, north, east */
  box: [number, number, number, number];
  /** How often a winter photo pass had open sky, in words. */
  clear: string;
  latest: SatellitePass | null;
}

export interface ShipMapResponse {
  areas: ShipArea[];
  contacts: ShipContact[];
  ships: Ship[];
  credit: string;
}

export interface ShipAreaResponse extends ShipArea {
  passes: SatellitePass[];
  contacts: ShipContact[];
  ships: Ship[];
  /** Absent or null: no day is read yet, which is not "nobody was heard". */
  heard_last?: HeardDay | null;
  /** Set when the public tracker behind the names here sends far fewer ships than usual. */
  tracker_low?: TrackerLow | null;
  /** Set when the tracker is as usual as a whole, but places few or no ships inside this water. */
  inside_low?: InsideLow | null;
  credit: string;
}

/** Who was heard in a water on the newest day that is read, about four days ago (Global Fishing Watch). */
export interface HeardDay {
  day: string;
  total: number;
  fishing: number;
  marked: number;
  ships: (Ship & { hours: number })[];
}

export interface TrackerLow {
  area: string;
  ships: number;
  usual: number | null;
  since: string;
  /** False when the tracker has not been asked for hours: `ships` then says nothing. */
  looked: boolean;
}

export interface InsideLow {
  /** In the last 24 hours. */
  ships: number;
  /** About what a good day brings: three days in four have fewer. */
  good_day: number;
  last: string;
}

export interface Sighting {
  source: string;
  area: string;
  seen_at: string;
  lat: number;
  lon: number;
  length_m: number | null;
  ship_key: string | null;
  label: string | null;
}

export interface ShipContactDetail extends ShipContact {
  picture: string | null;
  picture_taken: string | null;
  history: Sighting[];
}

export interface ShipDetail extends Ship {
  history: Sighting[];
}

export interface ShipRegisterResponse {
  total: number;
  marked: Partial<Record<MarkKind, number>>;
  ships: Ship[];
  credit: string;
}

/** Gravest first: the order marks are listed in. */
export const MARK_LABEL: Record<MarkKind, string> = {
  sanctioned: 'On the US sanctions list',
  listed_elsewhere: 'On another sanctions or watch list',
  attacked: 'Attacked or seized before',
  identity_conflict: 'Identity does not add up',
  went_quiet: 'Stopped reporting',
  gulf_regular: 'Gulf regular',
};

const GRAVITY = Object.keys(MARK_LABEL) as MarkKind[];

/** The mark a ship is coloured by. Being a regular is a fact about its route, not a warning. */
export function gravestMark(ship: Pick<Ship, 'marks'> | null): MarkKind | null {
  const held = new Set((ship?.marks ?? []).map((m) => m.mark));
  return GRAVITY.find((m) => m !== 'gulf_regular' && held.has(m)) ?? null;
}

export function shipName(ship: Pick<Ship, 'name' | 'imo' | 'mmsi'>): string {
  return ship.name || (ship.imo ? `IMO ${ship.imo}` : ship.mmsi ? `Radio number ${ship.mmsi}` : 'Unnamed ship');
}

export const LARGE_SHIP_M = 120;

export function isLargeShip(c: ShipContact): boolean {
  return !c.fixed && !c.fast_craft && c.length_m >= LARGE_SHIP_M;
}

const ships = (n: number, kind = '') => `${formatNumber(n, { decimals: 0 })} ${kind}${n === 1 ? 'ship' : 'ships'}`;

/** What the newest pass found, in one or two sentences. A look through cloud is never told as an empty sea. */
export function passWords(pass: SatellitePass | null): string {
  if (!pass) return 'No satellite pass has been read here yet.';
  const how = pass.source === 'photo' ? 'photo' : 'radar picture';
  if (pass.status !== 'done') return `Cloud covered the water in the newest ${how}, so it says nothing about ships.`;
  const found = `The newest ${how} shows ${ships(pass.hulls ?? 0)}, ${formatNumber(pass.large_hulls ?? 0, { decimals: 0 })} of them ${LARGE_SHIP_M} m or longer.`;
  if (pass.searched === null || pass.searched >= 0.95) return found;
  return `${found} ${Math.round(pass.searched * 100)}% of the water could be seen.`;
}

/** Large hulls set against ships reporting a position. The difference has several causes and is not graded, so it is told as a test. */
export function reportingWords(pass: SatellitePass | null): string | null {
  if (!pass || pass.status !== 'done' || pass.reporting === null || pass.reporting === 0 || pass.large_hulls === null) return null;
  const said = `${ships(pass.reporting)} reported a position here at that time, against ${ships(pass.large_hulls, 'large ')} in the picture.`;
  return `${said} We are still testing what the difference means: a ship can be missing because its tracker is off, or because the tracker site does not hear it.`;
}

/** "412 ships were heard here on 27 December 2026, 230 of them fishing boats. 2 are marked." */
export function heardWords(h: HeardDay): string {
  const day = new Date(`${h.day}T00:00:00Z`).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric', timeZone: 'UTC' });
  if (h.total === 0) return `No ship was heard here on ${day}. That can also mean that no satellite was listening.`;
  const n = (x: number) => formatNumber(x, { decimals: 0 });
  const fishing = h.fishing > 0 ? `, ${n(h.fishing)} of them fishing boats` : '';
  const marked = h.marked > 0 ? ` ${n(h.marked)} ${h.marked === 1 ? 'is' : 'are'} marked with a warning.` : '';
  return `${n(h.total)} ${h.total === 1 ? 'ship was' : 'ships were'} heard here on ${day}${fishing}.${marked}`;
}

/** Why there may be few names, when the public tracker has stopped or shrunk. */
export function trackerLowWords(low: TrackerLow | null | undefined): string | null {
  if (!low) return null;
  const meaning = 'Ships here may have no name for that reason. It does not mean the sea is empty.';
  if (!low.looked) return `The public ship tracker has not been read for some hours. ${meaning}`;
  const now = low.ships > 0 ? `only ${formatNumber(low.ships, { decimals: 0 })}` : 'no';
  const usual = low.usual ? `, where it usually shows about ${formatNumber(low.usual, { decimals: 0 })}` : '';
  return `The public ship tracker now shows ${now} ships in ${low.area}${usual}. ${meaning}`;
}

/** Why there may be few names, when the public tracker has gone silent inside one water only. */
export function insideLowWords(low: InsideLow | null | undefined): string | null {
  if (!low) return null;
  const goodDay = `a good day has about ${formatNumber(low.good_day, { decimals: 0 })}`;
  const meaning = 'The tracker may not be hearing ships here, so this does not show that traffic has stopped.';
  if (low.ships > 0) {
    return `The public ship tracker placed only ${formatNumber(low.ships, { decimals: 0 })} ${low.ships === 1 ? 'ship' : 'ships'} inside this water in the last 24 hours; ${goodDay}. ${meaning}`;
  }
  const last = new Date(low.last);
  const day = last.toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC' });
  const at = `${day} at ${last.toISOString().slice(11, 16)}`;
  return `The public ship tracker last placed a ship inside this water on ${at} UTC; ${goodDay}. ${meaning}`;
}

/** How sure the name on a hull is. "Unknown" is about our sources, not about the ship. */
export function verdictWords(c: ShipContact): string {
  if (c.fixed) return 'Something fixed, such as a small island, jetty, breakwater or platform. It is not counted as a ship.';
  if (c.fast_craft) return 'A fast boat with a long wake, not a cargo ship.';
  if (c.verdict === 'one' && c.ship) return `Probably ${shipName(c.ship)}: the only ship whose reported position, speed and size fit.`;
  if (c.verdict === 'shortlist') {
    const names = c.candidates.map((x) => x.name ?? 'an unnamed ship');
    return `Could be ${names.length > 1 ? `${names.slice(0, -1).join(', ')} or ${names[names.length - 1]}` : (names[0] ?? 'one of several ships')}.`;
  }
  return 'No name. None of our sources placed a ship here, which does not mean it was hiding.';
}

/** Where a position falls on an area's chart, in chart units. */
export function onChart(box: ShipArea['box'], width: number, height: number, lat: number, lon: number): { x: number; y: number } | null {
  const [south, west, north, east] = box;
  if (lat < south || lat > north || lon < west || lon > east) return null;
  return { x: ((lon - west) / (east - west)) * width, y: ((north - lat) / (north - south)) * height };
}
