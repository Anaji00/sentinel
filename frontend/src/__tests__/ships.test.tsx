import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { badgesThatFit } from '../components/map/ShipLayers';
import { HeardShips } from '../components/ships/HeardShips';
import { ShipChart } from '../components/ships/ShipChart';
import {
  gravestMark,
  heardWords,
  insideLowWords,
  onChart,
  passWords,
  reportingWords,
  shipName,
  trackerLowWords,
  verdictWords,
  type MarkKind,
  type SatellitePass,
  type Ship,
  type ShipContact,
} from '../lib/ships';

const ship = (name: string | null, marks: MarkKind[] = []): Ship => ({
  ship_key: `MMSI:${name}`, name, imo: null, mmsi: '538002222', vessel_type: null, flag: null, length_m: null, destination: null, lat: 26.5, lon: 56.3,
  speed_kn: null, course_deg: null, first_seen: null, last_seen: null, source: 'tracker',
  marks: marks.map((mark) => ({ mark, why: 'why', source: 'x', url: null, since: '2026-12-25T00:00:00Z' })),
});
const hull = (over: Partial<ShipContact> = {}): ShipContact => ({
  label: 'HZ-0001', area: 'hormuz', source: 'photo', seen_at: '2026-12-25T07:02:00Z', lat: 26.5, lon: 56.2, length_m: 240, width_m: 40, axis_deg: 40,
  heading_deg: null, fast_craft: false, fixed: false, sightings: 1, verdict: 'unknown', ship: null, candidates: [], ...over,
});
const pass = (over: Partial<SatellitePass> = {}): SatellitePass => ({
  scene: 'S', area: 'hormuz', source: 'photo', status: 'done', seen_at: '2026-12-25T07:02:00Z', searched: 1, hulls: 30, large_hulls: 18, fixed_hulls: 0,
  named: 1, reporting: 3, gap: 15, note: null, ...over,
});

describe('what a satellite pass says', () => {
  it('counts ships when the water could be seen', () => {
    expect(passWords(pass())).toBe('The newest photo shows 30 ships, 18 of them 120 m or longer.');
    expect(passWords(pass({ searched: 0.4, hulls: 1, large_hulls: 0 }))).toContain('40% of the water could be seen');
  });

  it('never tells a clouded or missing pass as an empty sea', () => {
    expect(passWords(pass({ status: 'cloudy', hulls: 0, large_hulls: 0 }))).toContain('says nothing about ships');
    expect(passWords(null)).toContain('No satellite pass');
  });

  it('never calls the difference hidden or dark ships, and stays silent when nobody was reporting', () => {
    const words = reportingWords(pass()) ?? '';
    expect(words).toContain('still testing');
    expect(words).not.toMatch(/dark|hidden|hiding/i);
    expect(reportingWords(pass({ reporting: 0 }))).toBeNull();
    expect(reportingWords(pass({ reporting: null }))).toBeNull();
  });
});

describe('when the public tracker stops or shrinks', () => {
  const low = { area: 'the Gulf', ships: 310, usual: 1980, since: '2027-01-01T00:00:00Z', looked: true };
  it('says why names are missing, and never that the sea is empty', () => {
    expect(trackerLowWords(low)).toContain('only 310 ships in the Gulf, where it usually shows about 1,980.');
    expect(trackerLowWords({ ...low, ships: 0, usual: null })).toContain('now shows no ships in the Gulf. Ships here');
    expect(trackerLowWords({ ...low, looked: false })).toMatch(/has not been read for some hours\. .*does not mean the sea is empty\.$/);
    for (const fine of [null, undefined]) expect(trackerLowWords(fine)).toBeNull();
  });
  it('names one silent water by its last ship, and never says that traffic stopped', () => {
    const words = insideLowWords({ ships: 0, good_day: 44, last: '2027-01-01T14:30:00Z' });
    expect(words).toContain('last placed a ship inside this water on 1 January');
    expect(words).toContain('14:30 UTC; a good day has about 44.');
    expect(words).toContain('does not show that traffic has stopped');
    expect(insideLowWords({ ships: 1, good_day: 20, last: '2027-01-01T14:30:00Z' })).toContain('placed only 1 ship inside this water in the last 24 hours');
    for (const fine of [null, undefined]) expect(insideLowWords(fine)).toBeNull();
  });
});

describe('who was heard by radio', () => {
  const day = { day: '2026-12-27', total: 412, fishing: 230, marked: 1, ships: [{ ...ship('LUCIA', ['sanctioned']), hours: 9 }] };
  it('counts the ships, and never tells an unheard day as an empty sea', () => {
    expect(heardWords(day)).toBe('412 ships were heard here on 27 December 2026, 230 of them fishing boats. 1 is marked with a warning.');
    expect(heardWords({ ...day, total: 0, fishing: 0, marked: 0, ships: [] })).toContain('That can also mean that no satellite was listening.');
  });
  it('names the ships, keeps them apart from the pictures, credits the source, and shows nothing for a water not read yet', () => {
    const html = renderToStaticMarkup(<HeardShips heard={day} />);
    for (const words of ['LUCIA', 'On the US sanctions list: why', 'be matched to the ships in the pictures', 'Global Fishing Watch (CC BY-NC 4.0)']) expect(html).toContain(words);
    expect(renderToStaticMarkup(<HeardShips heard={null} />)).toBe('');
  });
});

describe('what a ship is called', () => {
  it('gives no length for something fixed', () => {
    const area = { key: 'hormuz', name: 'Hormuz', box: [26, 56, 27, 57], clear: '', latest: null, passes: [], ships: [], credit: '' };
    const draw = (fixed: boolean) => renderToStaticMarkup(<ShipChart area={{ ...area, contacts: [hull({ fixed })] } as unknown as React.ComponentProps<typeof ShipChart>['area']} selected={null} onContact={() => undefined} onShip={() => undefined} />);
    expect(draw(true)).toContain('HZ-0001. Something fixed');
    expect(draw(false)).toContain('HZ-0001, about 240 m.');
  });

  it('says how sure the name is', () => {
    expect(verdictWords(hull({ verdict: 'one', ship: ship('LUCIA') }))).toContain('Probably LUCIA');
    const two = [{ ship_key: 'a', name: 'A', distance_m: 1, score: 1 }, { ship_key: 'b', name: null, distance_m: 1, score: 1 }];
    expect(verdictWords(hull({ verdict: 'shortlist', candidates: two }))).toBe('Could be A or an unnamed ship.');
    expect(verdictWords(hull())).toContain('does not mean it was hiding');
    expect(verdictWords(hull({ fixed: true }))).toContain('not counted as a ship');
    expect(shipName({ name: null, imo: null, mmsi: '1' })).toBe('Radio number 1');
  });

  it('colours by the gravest mark, and a regular visitor is not a warning', () => {
    expect(gravestMark(ship('A', ['went_quiet', 'sanctioned']))).toBe('sanctioned');
    expect(gravestMark(ship('A', ['gulf_regular']))).toBeNull();
  });
});

describe('drawing', () => {
  it('places a position on the chart and leaves out one beyond it', () => {
    expect(onChart([26, 56, 27, 57], 300, 200, 27, 56)).toEqual({ x: 0, y: 0 });
    expect(onChart([26, 56, 27, 57], 300, 200, 25, 56.5)).toBeNull();
  });

  it('draws a hull once, not again as the reported position of the same ship', () => {
    const lucia = ship('LUCIA');
    const area = { key: 'hormuz', name: 'Strait of Hormuz', box: [26.13, 55.7, 26.85, 56.95] as [number, number, number, number] };
    const html = renderToStaticMarkup(
      <ShipChart area={{ ...area, contacts: [hull({ verdict: 'one', ship: lucia })], ships: [lucia, ship('OTHER')] }} selected={null} onContact={() => {}} onShip={() => {}} />,
    );
    expect(html).toContain('OTHER, where it last reported');
    expect(html).not.toContain('LUCIA, where it last reported');
    expect(html).toContain('about 240 m. Probably LUCIA');
  });

  it('keeps the first badge where two would overlap, and both once zoomed in', () => {
    const near = [{ item: 'hormuz', x: 100, y: 50, wide: 30 }, { item: 'fujairah', x: 101, y: 55, wide: 30 }];
    expect(badgesThatFit(near, 1)).toEqual(['hormuz']);
    expect(badgesThatFit(near, 0.1)).toEqual(['hormuz', 'fujairah']);
  });
});
