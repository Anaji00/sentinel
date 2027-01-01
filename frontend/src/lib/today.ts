/**
 * What the front page may say, worked out from the readings behind it. Every sentence is built from a number that
 * arrived, and a reading that did not arrive is worded as not read.
 */

import type { MapLayersResponse, PlaceCard, PlacePage, PricePoint, Reading, TrafficCount, Verdict } from './places';
import type { SituationView } from './situation';

/** How each water is named inside a headline. */
export const SHORT_NAME: Record<string, string> = {
  hormuz: 'Hormuz',
  'bab-el-mandeb': 'Bab el-Mandeb',
  suez: 'The Suez Canal',
  'black-sea': 'The Bosporus',
  taiwan: 'The Taiwan Strait',
  cuba: 'The Yucatan Channel',
};

const WORSE: Record<Verdict, number> = { closed: 0, restricted: 1, unclear: 2, open: 3 };

/** The count that decides the verdict: the highest fresh one, because every count misses ships and none invents them. */
export function decidingCount(p: Pick<PlaceCard, 'counts'>): TrafficCount | null {
  const usable = p.counts.filter((c) => c.fresh && c.ratio !== null);
  return usable.length ? usable.reduce((a, b) => ((b.ratio ?? 0) > (a.ratio ?? 0) ? b : a)) : null;
}

/** The place the front page opens with: the worst verdict, then the least traffic left. */
export function leadPlace(cards: PlaceCard[]): PlaceCard | null {
  const left = (p: PlaceCard) => decidingCount(p)?.ratio ?? 1;
  return [...cards].sort((a, b) => WORSE[a.verdict] - WORSE[b.verdict] || left(a) - left(b))[0] ?? null;
}

const capital = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
const NUMBER = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'];

export function leadTitle(p: PlaceCard): string {
  const name = SHORT_NAME[p.key] ?? p.name;
  const inside = name.replace(/^The /, 'the ');
  const ratio = decidingCount(p)?.ratio ?? null;
  if (p.verdict === 'open') return `Ships are passing ${p.key === 'taiwan' ? 'through' : 'freely through'} ${inside}`;
  if (p.verdict === 'unclear' || ratio === null) return `Nobody can say how many ships use ${inside} today`;
  const lost = (1 - ratio) * 10;
  if (lost >= 9.5) return `Almost no ship is passing ${inside}`;
  // Rounded down, so the headline never claims more than was counted.
  const whole = Math.floor(lost + 0.05);
  if (whole >= 1) return `${name} has lost ${lost - whole > 0.25 ? 'more than ' : ''}${NUMBER[whole]} in ten of its ships`;
  return p.attacks_7d ? `Ships are being attacked near ${inside}` : `Fewer ships than normal are using ${inside}`;
}

/** Attacks in the last week as a sentence, or null where nobody collects reports for this water. */
export function attackSentence(p: Pick<PlacePage, 'attacks' | 'attacks_7d'>): string | null {
  if (!p.attacks) return null;
  if (!p.attacks.read || p.attacks_7d === null) return 'Reports of attacks were not read today.';
  if (p.attacks_7d === 0) return 'No attack on a ship was reported in the last seven days.';
  return `${capital(NUMBER[p.attacks_7d] ?? String(p.attacks_7d))} attack${p.attacks_7d === 1 ? ' on a ship was' : 's on ships were'} reported in the last seven days.`;
}

const DAY = 86_400_000;
const at = (day: string) => Date.parse(`${day.slice(0, 10)}T00:00:00Z`);

/** The newest value and its change against the reading nearest to a year earlier. Null when there is none within ten days. */
export function yearChange(series: PricePoint[]): { value: number; day: string; pct: number | null } | null {
  const last = series[series.length - 1];
  if (!last) return null;
  const want = at(last.day) - 365 * DAY;
  const near = series.reduce((a, b) => (Math.abs(at(b.day) - want) < Math.abs(at(a.day) - want) ? b : a));
  const usable = Math.abs(at(near.day) - want) <= 10 * DAY && near.value > 0;
  return { value: last.value, day: last.day, pct: usable ? (last.value / near.value - 1) * 100 : null };
}

export function dayWords(day: string): string {
  return new Date(at(day)).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC' });
}

export interface ChainStep {
  /** Null when the source was not read. */
  figure: string | null;
  words: string;
  source: string;
}

const moved = (pct: number | null) => (pct === null ? '' : `, ${pct >= 0 ? 'up' : 'down'} ${Math.abs(pct).toFixed(0)}% in a year`);

/** From the strait to the pump, for a place whose fuel prices are held. */
export function chainSteps(p: PlacePage): ChainStep[] {
  const count = decidingCount(p);
  const plant = p.plants?.items[0];
  const pass = plant?.days[plant.days.length - 1];
  const oil = yearChange(p.prices?.oil ?? []);
  const gas = yearChange(p.prices?.gasoline ?? []);
  const lost = count?.ratio != null ? Math.round((1 - count.ratio) * 100) : null;
  const inside = (SHORT_NAME[p.key] ?? p.name).replace(/^The /, 'the ');
  return [
    {
      figure: lost === null ? null : lost >= 0 ? `${lost}% fewer` : `${-lost}% more`,
      words: `ships through ${inside} than in ${p.normal_label.replace(/ \(.*\)$/, '')}`,
      source: count?.newest ? `${count.label}, to ${dayWords(count.newest)}` : 'No fresh ship count',
    },
    {
      figure: plant && pass ? `${pass.lit} of ${plant.steady}` : null,
      words: `flares burning at ${plant?.name ?? 'the gas plants on the coast'}. Before the war about ${plant ? Math.round(plant.before) : 'all'} were`,
      source: pass ? `Satellite picture, ${dayWords(pass.day)}` : 'No satellite pass read',
    },
    {
      figure: oil ? `$${oil.value.toFixed(0)}` : null,
      words: `for a barrel of Brent oil${moved(oil?.pct ?? null)}`,
      source: oil ? `Brent futures, close on ${dayWords(oil.day)}` : 'No price read',
    },
    {
      figure: gas ? `$${gas.value.toFixed(2)}` : null,
      words: `for a US gallon of gasoline${moved(gas?.pct ?? null)}`,
      source: gas ? `US Energy Information Administration, ${dayWords(gas.day)}` : 'No price read',
    },
  ];
}

export interface Unseen {
  what: string;
  why: string;
}

const LAYER_WORDS: [keyof MapLayersResponse, string, string][] = [
  ['attacks', 'Attacks on ships', 'no attacks'],
  ['aircraft', 'Military aircraft', 'no aircraft'],
  ['jamming', 'GPS jamming', 'no jamming'],
  ['airspace', 'Airspace warnings', 'no warnings'],
  ['blackouts', 'Internet blackouts', 'no blackouts'],
];

/** Everything the front page would need and did not get, each with its reason. Empty only when every reading arrived. */
export function unseenToday(s: {
  layers: MapLayersResponse | undefined;
  layersFailed: boolean;
  cards: PlaceCard[] | undefined;
  cardsFailed: boolean;
  situation: SituationView;
}): Unseen[] {
  const out: Unseen[] = [];
  if (s.cardsFailed) out.push({ what: 'Ships through the straits', why: 'Our own server did not answer, so no count is shown.' });
  const late = (s.cards ?? []).filter((c) => !c.counts.some((x) => x.fresh));
  if (late.length) {
    out.push({ what: 'Ship counts', why: `No fresh count for ${late.map((c) => (SHORT_NAME[c.key] ?? c.name).replace(/^The /, 'the ')).join(', ')}. We can't say how busy ${late.length === 1 ? 'it is' : 'they are'}.` });
  }
  if (s.layersFailed) out.push({ what: 'Aircraft, jamming, blackouts and attacks', why: 'Our own server did not answer, so none of them were checked.' });
  for (const [key, what, none] of LAYER_WORDS) {
    const r: Reading<unknown> | undefined = s.layers?.[key];
    if (r && !r.read) out.push({ what, why: `${r.credit} did not answer${r.as_of ? `. Last read ${dayWords(r.as_of)}` : ''}. That isn't the same as ${none}.` });
  }
  if (s.situation.state === 'failed') out.push({ what: 'Crisis check', why: 'It could not be run, so nothing here says the world is calm.' });
  else for (const name of s.situation.notRead) out.push({ what: capital(name), why: 'Missing or out of date, so the crisis check ran without it.' });
  return out;
}

export interface OwnershipCounts {
  total: number;
  vanguard: number;
  blackrock: number;
  others: number;
  /** Whole percent led by the two. */
  share: number;
}

export function ownershipCounts(o: { concentration?: { companies?: number }; largest_holder?: { filer_id: string; companies: number }[] } | undefined): OwnershipCounts | null {
  const total = o?.concentration?.companies ?? 0;
  if (!total) return null;
  const by = new Map((o?.largest_holder ?? []).map((h) => [h.filer_id, h.companies]));
  const vanguard = by.get('VANGUARD') ?? 0;
  const blackrock = by.get('BLACKROCK') ?? 0;
  return { total, vanguard, blackrock, others: Math.max(0, total - vanguard - blackrock), share: Math.round(((vanguard + blackrock) / total) * 100) };
}
