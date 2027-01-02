/**
 * Shapes and words for the pages about sensitive places (services/api_gateway/routes/places.py).
 * A source with `read: false` is worded as not read everywhere. It is never drawn or written as "none".
 */

import type { HeardDay, InsideLow, TrackerLow } from './ships';
export type Verdict = 'open' | 'restricted' | 'closed' | 'unclear';

export interface Reading<T> {
  read: boolean;
  as_of: string | null;
  credit: string;
  note: string;
  items: T[];
}

export interface TrafficCount {
  source: 'portwatch' | 'tracker';
  label: string;
  per_day: number | null;
  newest: string | null;
  days: number;
  normal_per_day: number | null;
  ratio: number | null;
  recent_ratio: number | null;
  fresh: boolean;
}

export interface MilitaryAircraft {
  icao24: string;
  callsign: string | null;
  type_code: string | null;
  type_name: string | null;
  role: string;
  operator: string | null;
  lat: number;
  lon: number;
  altitude_ft: number | null;
  speed_kn: number | null;
  track_deg: number | null;
  circling: boolean;
  seen_at: string;
}

export interface JammedCell {
  h3_index: string;
  lat: number;
  lon: number;
  tier: string;
  good_aircraft: number;
  bad_aircraft: number;
  bad_pct: number;
}

export interface AirspaceWarning {
  title: string;
  country: string | null;
  link: string | null;
  valid_until: string | null;
  zone_ids: string[];
}

export interface ShipAttack {
  incident_id: string;
  kind: string;
  attack: boolean;
  lat: number;
  lon: number;
  occurred_at: string;
  vessel_type: string;
  place: string;
  fire: boolean;
  sunk: boolean;
  abandoned: boolean;
  casualty: boolean;
  report: string;
}

export interface SeaWarning {
  warning_id: string;
  lat: number;
  lon: number;
  text: string;
  issued: string | null;
}

export interface Blackout {
  country_code: string;
  country: string;
  level: string;
  drop_pct: number | null;
  since: string;
}

export interface MapLayersResponse {
  attacks: Reading<ShipAttack>;
  aircraft: Reading<MilitaryAircraft>;
  jamming: Reading<JammedCell>;
  airspace: Reading<AirspaceWarning>;
  blackouts: Reading<Blackout>;
}

export interface PlaceCard {
  key: string;
  name: string;
  why: string;
  verdict: Verdict;
  headline: string;
  reasons: string[];
  counts: TrafficCount[];
  attacks_7d: number | null;
}

export interface WeekPoint {
  week_ending: string;
  per_day: number;
}

export interface PricePoint {
  day: string;
  value: number;
}

export interface PlantDay {
  day: string;
  lit: number;
}

export interface PlantHeat {
  key: string;
  name: string;
  what: string;
  steady: number;
  before: number;
  days: PlantDay[];
  reference_pictures: PlantDay[];
  picture_day: string | null;
  latest_scene?: string | null;
  latest_seen_at?: string | null;
}

export interface CargoRevision {
  obs_date: string;
  initial_total: number;
  latest_total: number;
  delta: number;
}

export interface CargoMix {
  days_averaged: number;
  latest_date: string | null;
  tanker_per_day: number;
  container_per_day: number;
  dry_bulk_per_day: number;
  general_cargo_per_day: number;
  roro_per_day: number;
  import_tons_per_day: number | null;
  export_tons_per_day: number | null;
  revisions: CargoRevision[];
}

export interface PlacePage extends PlaceCard {
  /** south, west, north, east */
  box: [number, number, number, number];
  labels: { name: string; lat: number; lon: number }[];
  ship_areas: string[];
  normal_label: string;
  recent_label: string | null;
  history: Partial<Record<TrafficCount['source'], WeekPoint[]>>;
  attacks: Reading<ShipAttack> | null;
  aircraft: Reading<MilitaryAircraft>;
  jamming: Reading<JammedCell>;
  airspace: Reading<AirspaceWarning>;
  sea_warnings: Reading<SeaWarning>;
  blackouts: Reading<Blackout>;
  countries: Record<string, string>;
  prices: { gasoline: PricePoint[]; oil: PricePoint[] } | null;
  plants: Reading<PlantHeat> | null;
  cargo_mix?: CargoMix | null;
}

export interface PlaceReplay {
  read: boolean;
  start: string | null;
  end: string | null;
  step_hours: number;
  ships: number;
  cut: boolean;
  note: string;
  /** Each ship is [lon, lat, 1 for a tanker]. */
  frames: { at: string; ships: [number, number, number][] }[];
}

/** The parts of services/api_gateway/routes/ships.py the place pages use. */
export interface SeenHull {
  label: string;
  source: 'photo' | 'radar';
  seen_at: string;
  lat: number;
  lon: number;
  length_m: number;
  fixed: boolean;
  fast_craft: boolean;
  verdict: 'one' | 'shortlist' | 'unknown';
  ship: { ship_key: string; name: string | null; vessel_type: string | null; flag: string | null; marks: { mark: string; why: string }[] } | null;
  candidates: { ship_key: string; name: string | null }[];
}

export interface SearchedWater {
  key: string;
  name: string;
  clear: string;
  passes: { source: 'photo' | 'radar'; status: string; seen_at: string | null; searched: number | null }[];
  contacts: SeenHull[];
  heard_last?: HeardDay | null;
  tracker_low?: TrackerLow | null;
  inside_low?: InsideLow | null;
  credit: string;
}

type Measured = Pick<SeenHull, 'length_m' | 'source'>;

/**
 * Above this a measured length is not given. In a photo: no ship afloat is longer than 400 m. By radar, glare from strong steel lengthens some
 * ships by 100 m or more. Against photos (26 Dec 2026), 4 of 57 readings of 300 to 350 m were over 40 m too long, and 13 of 14 above that in the Gulf.
 */
const LONGEST_TRUSTED_M: Record<SeenHull['source'], number> = { photo: 400, radar: 350 };

const tens = (h: Measured): number => Math.round(h.length_m / 10) * 10;

export function lengthUnclear(h: Measured): boolean {
  return tens(h) > LONGEST_TRUSTED_M[h.source];
}

/** A hull's length as far as the picture shows it. Radar blur is taken off before it is stored (shared/utils/ship_detect.py). */
export function lengthWords(h: Measured): string {
  return lengthUnclear(h) ? 'length unclear' : `about ${tens(h)} m`;
}

/** Why a length is not given, for a place with room to say it. */
export function lengthNote(h: Measured): string | null {
  if (!lengthUnclear(h)) return null;
  return h.source === 'radar'
    ? 'Radar glare can add 100 metres or more to a large ship.'
    : 'The bright patch is longer than any ship afloat. It may be ships side by side, or blur in the picture.';
}

/** Ships in the newest usable picture, longest first and those with no usable length last. Jetties and moored platforms are left out. */
export function shipsSeen(area: SearchedWater): SeenHull[] {
  return area.contacts.filter((c) => !c.fixed).sort(byLength);
}

export function byLength(a: Measured, b: Measured): number {
  return Number(lengthUnclear(a)) - Number(lengthUnclear(b)) || b.length_m - a.length_m;
}

/** Who a hull is. No name means that our sources placed no ship there, never that the ship is hiding. */
export function hullWords(c: SeenHull): string {
  if (c.verdict === 'one' && c.ship) return c.ship.name ? `Probably ${c.ship.name}` : 'Fits one ship, whose name is not known';
  if (c.verdict === 'shortlist') {
    const names = c.candidates.map((s) => s.name).filter((n): n is string => !!n);
    return names.length ? `Could be ${names.slice(0, 3).join(' or ')}` : `One of ${c.candidates.length} possible ships`;
  }
  return 'No name from our sources';
}

export const VERDICT_WORDS: Record<Verdict, { word: string; tone: string }> = {
  open: { word: 'Open', tone: 'text-positive' },
  restricted: { word: 'Restricted', tone: 'text-caution' },
  closed: { word: 'Closed', tone: 'text-negative' },
  unclear: { word: 'Unclear', tone: 'text-ink-dim' },
};

/** "Not read", or the number of items. For layer switches and tile values. */
export function countWords(reading: Reading<unknown> | null | undefined): string {
  if (!reading) return '…';
  return reading.read ? String(reading.items.length) : 'not read';
}

/** The sentence under a panel that has nothing to list. */
export function emptyWords(reading: Reading<unknown>, none: string): string {
  if (reading.read) return none;
  return `Not read: ${reading.credit} did not answer${reading.as_of ? `, last read ${reading.as_of.slice(0, 10)}` : ''}. This does not mean there is nothing.`;
}

export function shipsADay(n: number | null): string {
  if (n === null) return 'not read';
  return n >= 10 ? String(Math.round(n)) : n.toFixed(1).replace(/\.0$/, '');
}

/** "a tanker", "an offshore supply vessel", "a cargo ship". */
export function shipWords(kind: string): string {
  const word = kind.trim().toLowerCase();
  const named = /(tanker|tug|carrier|ship|vessel|boat|yacht|barge|dhow|dredger)$/.test(word);
  const name = !word || word === 'unknown' ? 'ship' : named ? word : `${word} ship`;
  return `${/^[aeiou]/.test(name) ? 'an' : 'a'} ${name}`;
}

/** "25 of 34 flare spots were burning on 24 Dec 2026. Before the war about 33 were." */
export function plantWords(p: PlantHeat): string {
  const last = p.days[p.days.length - 1];
  if (!last) return 'No clear satellite pass yet.';
  const day = new Date(`${last.day}T00:00:00Z`).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' });
  return `${last.lit} of ${p.steady} flare spots were burning on ${day}. Before the war about ${Math.round(p.before)} were.`;
}

/** What a report says happened to the ship, worst first. */
export function attackOutcome(a: ShipAttack): string {
  const parts = [a.sunk && 'sunk', a.casualty && 'people hurt or killed', a.fire && 'fire', a.abandoned && 'crew left the ship'].filter(Boolean);
  return parts.join(', ');
}

/** Country names on the map that an airspace warning is about. A warning for open water names none. */
export function warnedCountries(warnings: AirspaceWarning[], names: readonly string[]): Set<string> {
  const out = new Set<string>();
  for (const name of names) {
    const word = new RegExp(`(^|[^A-Za-z])${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}($|[^A-Za-z])`);
    if (warnings.some((w) => word.test(w.country ?? '') || word.test(w.title))) out.add(name);
  }
  return out;
}

/** What this page has no reading for: a source that did not answer, or one that does not exist for this water. */
export function placeUnseen(p: PlacePage): { what: string; why: string }[] {
  const out: { what: string; why: string }[] = [];
  const feeds: [string, Reading<unknown> | null, string][] = [
    ['Attacks on ships', p.attacks, 'No free source collects reports of attacks for this water.'],
    ['Military aircraft', p.aircraft, ''],
    ['GPS jamming', p.jamming, ''],
    ['Airspace warnings', p.airspace, ''],
    ['Official warnings to ships', p.sea_warnings, ''],
    ['Internet blackouts', p.blackouts, ''],
  ];
  for (const [what, reading, none] of feeds) {
    if (!reading) out.push({ what, why: none });
    else if (!reading.read) out.push({ what, why: emptyWords(reading, '') });
  }
  if (p.plants && !p.plants.read) out.push({ what: 'Gas plants', why: 'Newer satellite passes were not read.' });
  if (!p.ship_areas.length) out.push({ what: 'Ships from space', why: 'This water is not searched by satellite.' });
  for (const c of p.counts) if (!c.fresh) out.push({ what: c.label, why: c.newest ? `Its last count is from ${c.newest}, too old to use.` : 'No count is stored.' });
  return out;
}
