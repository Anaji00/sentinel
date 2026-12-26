import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { coverBox, PLACE_BOX, photoSpots, project } from '../lib/chart';
import type { PlaceCard, PlacePage, TrafficCount } from '../lib/places';
import { readSituation } from '../lib/situation';
import { attackSentence, chainSteps, decidingCount, leadPlace, leadTitle, ownershipCounts, unseenToday, yearChange } from '../lib/today';

const count = (ratio: number | null, over: Partial<TrafficCount> = {}): TrafficCount => ({
  source: 'tracker',
  label: 'Hormuz tracker',
  newest: '2026-12-18',
  days: 7,
  per_day: ratio === null ? null : ratio * 138,
  normal_per_day: 138,
  ratio,
  recent_ratio: null,
  fresh: ratio !== null,
  ...over,
});

const card = (over: Partial<PlaceCard>): PlaceCard => ({
  key: 'hormuz',
  name: 'Strait of Hormuz',
  why: '',
  verdict: 'restricted',
  headline: '',
  reasons: [],
  counts: [count(0.2)],
  attacks_7d: 0,
  ...over,
});

describe('the front page headline', () => {
  it('is decided by the highest fresh count, never by an old one', () => {
    const c = card({ counts: [count(0.03), count(0.2), count(0.9, { fresh: false })] });
    expect(decidingCount(c)?.ratio).toBe(0.2);
    expect(leadTitle(c)).toBe('Hormuz has lost eight in ten of its ships');
  });

  it('never claims more than was counted', () => {
    expect(leadTitle(card({ counts: [count(0.46)] }))).toBe('Hormuz has lost more than five in ten of its ships');
    expect(leadTitle(card({ counts: [count(0.21)] }))).toBe('Hormuz has lost more than seven in ten of its ships');
    expect(leadTitle(card({ counts: [count(0.03)] }))).toBe('Almost no ship is passing Hormuz');
  });

  it('says nobody can say when there is no fresh count', () => {
    expect(leadTitle(card({ verdict: 'unclear', counts: [count(null)] }))).toBe('Nobody can say how many ships use Hormuz today');
  });

  it('opens with the worst water, then the emptiest', () => {
    const open = card({ key: 'black-sea', verdict: 'open', counts: [count(0.9)] });
    const mild = card({ key: 'suez', counts: [count(0.52)] });
    expect(leadPlace([open, mild, card({})])?.key).toBe('hormuz');
    expect(leadPlace([])).toBeNull();
  });
});

describe('what the front page says about attacks', () => {
  const read = { read: true, items: [], as_of: null, credit: 'UKMTO' } as unknown as PlacePage['attacks'];
  it('keeps not read, none and no source apart', () => {
    expect(attackSentence({ attacks: read, attacks_7d: 7 })).toBe('Seven attacks on ships were reported in the last seven days.');
    expect(attackSentence({ attacks: read, attacks_7d: 0 })).toBe('No attack on a ship was reported in the last seven days.');
    expect(attackSentence({ attacks: read, attacks_7d: null })).toBe('Reports of attacks were not read today.');
    expect(attackSentence({ attacks: null, attacks_7d: null })).toBeNull();
  });
});

describe('from the strait to the pump', () => {
  it('leaves a figure empty when its source was not read', () => {
    const page = { ...card({ counts: [count(null)] }), normal_label: 'the year before the war (to 27 Feb 2026)', plants: null, prices: null } as unknown as PlacePage;
    const steps = chainSteps(page);
    expect(steps).toHaveLength(4);
    expect(steps.every((s) => s.figure === null)).toBe(true);
  });

  it('compares a price with the reading a year earlier, or gives no change', () => {
    expect(yearChange([{ day: '2025-12-19', value: 50 }, { day: '2026-12-20', value: 75 }])?.pct).toBeCloseTo(50);
    expect(yearChange([{ day: '2026-10-01', value: 50 }, { day: '2026-12-20', value: 75 }])?.pct).toBeNull();
    expect(yearChange([])).toBeNull();
  });
});

describe('what could not be seen', () => {
  it('names every part that failed instead of showing nothing', () => {
    const out = unseenToday({ layers: undefined, layersFailed: true, cards: undefined, cardsFailed: true, situation: readSituation(undefined, new Error('down')) });
    expect(out.map((u) => u.what)).toEqual(['Ships through the straits', 'Aircraft, jamming, blackouts and attacks', 'Crisis check']);
  });
});

describe('who owns the companies', () => {
  it('counts the two largest and everyone else, and gives nothing without filings', () => {
    expect(
      ownershipCounts({ concentration: { companies: 100 }, largest_holder: [{ filer_id: 'VANGUARD', companies: 50 }, { filer_id: 'BLACKROCK', companies: 30 }] }),
    ).toEqual({ total: 100, vanguard: 50, blackrock: 30, others: 20, share: 80 });
    expect(ownershipCounts(undefined)).toBeNull();
    expect(ownershipCounts({ concentration: { companies: 0 } })).toBeNull();
  });
});

describe('a chart that covers its frame', () => {
  it('shows no edge of the water at any shape, and keeps the focus in sight', () => {
    for (const [w, h] of [[1440, 640], [390, 420]]) {
      const v = coverBox(PLACE_BOX.hormuz, w, h, { lat: 26.5, lon: 56.4 });
      const nw = project(v, 47.5, 30.6);
      const se = project(v, 60, 23);
      expect(nw.x).toBeLessThan(0.5);
      expect(nw.y).toBeLessThan(0.5);
      expect(se.x).toBeGreaterThan(w - 0.5);
      expect(se.y).toBeGreaterThan(h - 0.5);
      const f = project(v, 56.4, 26.5);
      expect(f.x > 0 && f.x < w && f.y > 0 && f.y < h).toBe(true);
    }
  });

  it('puts photos beside the chart in the order of what they show, and none for a ship outside it', () => {
    const v = coverBox(PLACE_BOX.hormuz, 1000, 600);
    const spots = photoSpots([{ item: 'low', x: 900, y: 500 }, { item: 'high', x: 880, y: 100 }, { item: 'gone', x: 1200, y: 100 }], v, { w: 100, h: 100, gap: 10, edge: 20 });
    expect(spots.map((s) => s.item)).toEqual(['high', 'low']);
  });

  it('draws the same waters the server watches', () => {
    const py = readFileSync(new URL('../../../shared/utils/sensitive_places.py', import.meta.url), 'utf-8');
    for (const box of Object.values(PLACE_BOX)) {
      const pattern = box.map((n) => `${n.toFixed(1).replace('.', '\\.')}`).join(',\\s*');
      expect(py, String(box)).toMatch(new RegExp(pattern));
    }
  });
});
