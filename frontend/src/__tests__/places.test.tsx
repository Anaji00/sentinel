import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { chokepointWords, feedProblem } from '../lib/intelHub';
import { fitBox, labelSides } from '../components/places/PlaceMap';
import { VerdictLine } from '../components/places/PlaceView';
import { attackOutcome, countWords, hullWords, plantWords, shipsSeen, emptyWords, shipsADay, shipWords, warnedCountries, type PlantHeat, type Reading, type SearchedWater, type SeenHull, type ShipAttack } from '../lib/places';

const reading = (over: Partial<Reading<unknown>> = {}): Reading<unknown> => ({ read: true, as_of: null, credit: 'GPSJam', note: '', items: [], ...over });

describe('places', () => {
  it('never words an unread source as nothing', () => {
    expect(countWords(reading())).toBe('0');
    expect(countWords(reading({ read: false }))).toBe('not read');
    expect(countWords(undefined)).toBe('…');
    expect(emptyWords(reading(), 'None.')).toBe('None.');
    const unread = emptyWords(reading({ read: false, as_of: '2026-12-20T01:00:00Z' }), 'None.');
    expect(unread).toContain('Not read: GPSJam did not answer, last read 2026-12-20');
    expect(unread).toContain('does not mean there is nothing');
    expect(shipsADay(null)).toBe('not read');
    expect([shipsADay(3.14), shipsADay(3), shipsADay(27.4)]).toEqual(['3.1', '3', '27']);
  });

  it('words an attack', () => {
    const attack = { sunk: false, casualty: true, fire: true, abandoned: false } as ShipAttack;
    expect(attackOutcome(attack)).toBe('people hurt or killed, fire');
    expect([shipWords('Cargo'), shipWords('Tanker'), shipWords('Offshore'), shipWords('')]).toEqual(['a cargo ship', 'a tanker', 'an offshore ship', 'a ship']);
  });

  it('matches whole country names only', () => {
    const warning = [{ title: 'Airspace of Iran', country: null, link: null, valid_until: null, zone_ids: [] }];
    expect([...warnedCountries(warning, ['Iran', 'Ira', 'Iraq'])]).toEqual(['Iran']);
  });

  it('fits a box to any width and keeps its shape', () => {
    const wide = fitBox([23.2, 47.5, 30.5, 59], 1000);
    const phone = fitBox([23.2, 47.5, 30.5, 59], 360);
    expect(wide.height / 1000).toBeCloseTo(phone.height / 360, 1);
    expect(wide.scale / phone.scale).toBeCloseTo(1000 / 360, 1);
    expect(wide.center[0]).toBeCloseTo(53.25);
  });

  it('words a strait by its level against normal, and only then by the month', () => {
    const row = { chokepoint: 'strait_of_hormuz', transit_z_30d: 0.1, level: 0.04 } as Parameters<typeof chokepointWords>[0];
    expect(chokepointWords(row)).toEqual({ text: '4% of normal, steady this month', tone: 'bad' });
    expect(chokepointWords({ ...row, level: null }).text).toBe('Steady this month');
    expect(chokepointWords({ ...row, level: null, transit_z_30d: null }).text).toBe('No recent comparison');
  });

  it('says why an empty feed is empty', () => {
    const status = { state: 'failing', reason: 'HTTP 400', since: '', last_ok_at: '2026-12-20T00:00:00Z', failures: 4 };
    const feeds = { ioda: status, gdacs: { ...status, state: 'ok' }, reliefweb: { ...status, state: 'not_set_up' } } as never;
    expect(feedProblem({ feeds }, 'gdacs')).toBeNull();
    expect(feedProblem({ feeds }, 'ioda')).toContain('last answered on 2026-12-20');
    expect(feedProblem({ feeds }, 'reliefweb')).toContain('not set up');
    expect(feedProblem({}, 'ioda')).toContain('Not read');
  });

  it('keeps place names apart and inside the map', () => {
    const dots = [
      { x: 300, y: 100, name: 'Strait of Hormuz' },
      { x: 250, y: 200, name: 'Dubai' },
      { x: 280, y: 202, name: 'Fujairah' },
      { x: 265, y: 201, name: 'Sharjah' },
    ];
    expect(labelSides(dots, 360, 1)).toEqual(['end', 'start', null, null]);
    expect(labelSides(dots, 360, 16)).toEqual(['start', 'start', 'start', 'start']);
  });

  it('names a hull only as far as the sources go, and never calls it hidden', () => {
    const hull = { label: 'HZ-0001', length_m: 230, fixed: false, verdict: 'unknown', ship: null, candidates: [] } as unknown as SeenHull;
    const ship = { ship_key: 'IMO:1', name: 'LUCIA', vessel_type: null, flag: null, marks: [] };
    expect(hullWords(hull)).toBe('No name from our sources');
    expect(hullWords({ ...hull, verdict: 'one', ship })).toBe('Probably LUCIA');
    expect(hullWords({ ...hull, verdict: 'shortlist', candidates: [ship, { ship_key: '2', name: null }] })).toBe('Could be LUCIA');
    expect(hullWords({ ...hull, verdict: 'shortlist', candidates: [{ ship_key: '2', name: null }] })).toBe('One of 1 possible ships');
    const area = { contacts: [{ ...hull, length_m: 90 }, { ...hull, fixed: true, length_m: 400 }, hull] } as unknown as SearchedWater;
    expect(shipsSeen(area).map((c) => c.length_m)).toEqual([230, 90]);
  });

  it('says how many flames a plant has against before the war', () => {
    const plant = { steady: 34, before: 33.1, days: [{ day: '2026-12-24', lit: 25 }] } as PlantHeat;
    expect(plantWords(plant)).toBe('25 of 34 flare spots were burning on 24 Dec 2026. Before the war about 33 were.');
    expect(plantWords({ ...plant, days: [] })).toBe('No clear satellite pass yet.');
  });

  it('shows the verdict with its reasons', () => {
    const html = renderToStaticMarkup(<VerdictLine place={{ verdict: 'unclear', headline: 'No count is fresh enough.', reasons: ['Attack reports: not read.'] }} />);
    expect(html).toContain('Unclear');
    expect(html).toContain('Attack reports: not read.');
  });
});
