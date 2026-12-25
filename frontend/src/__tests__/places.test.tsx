import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { chokepointWords, feedProblem } from '../lib/intelHub';
import { fitBox, labelSides } from '../components/places/PlaceMap';
import { VerdictLine } from '../components/places/PlaceView';
import { attackOutcome, countWords, emptyWords, shipsADay, shipWords, warnedCountries, type Reading, type ShipAttack } from '../lib/places';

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

  it('shows the verdict with its reasons', () => {
    const html = renderToStaticMarkup(<VerdictLine place={{ verdict: 'unclear', headline: 'No count is fresh enough.', reasons: ['Attack reports: not read.'] }} />);
    expect(html).toContain('Unclear');
    expect(html).toContain('Attack reports: not read.');
  });
});
