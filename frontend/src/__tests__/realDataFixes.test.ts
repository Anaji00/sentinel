import { describe, expect, it } from 'vitest';
import { filingDates } from '../components/StockFront';
import { saysSomething } from '../components/IntelligenceFeed';
import { labelSides } from '../components/places/PlaceMap';
import { holdingWords } from '../lib/bookReplay';
import { plainHeadline } from '../lib/format';
import { oldBacklog, plainEventText } from '../lib/plainEvent';
import { lengthNote, lengthWords, type SearchedWater, type SeenHull } from '../lib/places';
import { pickForPhotos } from '../lib/seenShips';
import { trafficLine, type SituationView } from '../lib/situation';
import { marketPartWords, type MarketPart } from '../lib/tradeRecord';
import type { NormalizedEvent } from '../lib/types';

/** Faults seen on the live site with real data on 26 Dec 2026. */
describe('what real data showed', () => {
  it('never states a length no ship has, and calls every other length a measurement', () => {
    const hull = (length_m: number, source: 'photo' | 'radar' = 'radar') => ({ label: `S${length_m}`, length_m, source, fixed: false }) as SeenHull;
    expect(lengthWords(hull(506))).toBe('length unclear');
    expect(lengthNote(hull(506))).toContain('glare can add 100 metres');
    expect(lengthWords(hull(336))).toBe('about 340 m');
    expect(lengthWords(hull(336, 'photo'))).toBe('about 340 m');
    expect(lengthWords(hull(385))).toBe('length unclear');
    expect(lengthNote(hull(430, 'photo'))).toContain('longer than any ship afloat');
    expect(lengthWords(hull(400, 'photo'))).toBe('about 400 m');
    expect(lengthNote(hull(336))).toBeNull();
    const waters = [[hull(506)], [hull(230), hull(340), hull(500)]].map((contacts) => ({ contacts }) as unknown as SearchedWater);
    expect(pickForPhotos(waters, 4).map((h) => h.length_m)).toEqual([340, 506, 230, 500]);
  });

  it('says why the model portfolio holds nothing, without speaking for the practice account', () => {
    const reason = 'The monthly model no longer passes its evidence gates: the overlay is closed and the portfolio is plain SPY until it does.';
    const orders = [{ ticker: 'MU', action: 'SELL', kind: 'rebalance', decided_on: '2026-12-22', reason }];
    const words = holdingWords(0, 0, orders, null);
    expect(words).toContain('failed one of its nightly evidence checks on 22 December');
    // Updated on purpose (26 Dec 2026): a closed book no longer waits for the old book's date.
    expect(words).toContain('chooses again on the first night the model passes');
    expect(words).not.toMatch(/account/);
    expect(holdingWords(0, 0, [], 15)).not.toContain('evidence');
    expect(holdingWords(5, 4, orders, 6)).toBe('It holds 5 buys and 4 shorts on top of an S&P 500 core, and chooses again in 6 trading days.');
  });

  it('calls failed events old only when every date is known and none is recent', () => {
    const now = new Date('2026-12-26T09:00:00Z');
    expect(oldBacklog([{ outstanding: 9, newest: '2026-12-13T04:00:00Z' }], now)).toBe('13 December');
    expect(oldBacklog([{ outstanding: 9, newest: '2026-12-13T04:00:00Z' }, { outstanding: 0, newest: '2026-12-26T01:00:00Z' }], now)).toBeNull();
    expect(oldBacklog([{ outstanding: 9, newest: null }], now)).toBeNull();
    expect(oldBacklog([], now)).toBeNull();
  });

  it('dates each fund by its own filing', () => {
    expect(filingDates([{ filer: 'A Fund', period: '2026-09-30' }, { filer: 'B Fund', period: '2026-09-30' }])).toBe('Holdings as of Sep 30, 2026.');
    const mixed = filingDates([{ filer: 'Vanguard', period: '2025-12-31' }, { filer: 'BlackRock', period: '2026-09-30' }]);
    expect(mixed).toContain('Sep 30, 2026, except older filings from');
    expect(mixed).toContain('Vanguard (Dec 31, 2025)');
  });

  it('reads headlines without tags, and keeps a plain less-than sign', () => {
    expect(plainHeadline('<p>Crackdown closes loophole</p>')).toBe('Crackdown closes loophole');
    expect(plainHeadline('&lt;p&gt;Crackdown&lt;/p&gt;')).toBe('Crackdown');
    expect(plainHeadline('Yield < 4% and > 3%')).toBe('Yield < 4% and > 3%');
  });

  it('drops rows with nothing to read but keeps short real headlines', () => {
    const row = (headline: string, summary = '') => ({ event_id: '1', headline, summary }) as unknown as NormalizedEvent;
    expect(saysSomething(row(''))).toBe(false);
    expect(saysSomething(row('Myanmar in Global'))).toBe(false);
    expect(saysSomething(row('Middle East in Middle East'))).toBe(false);
    expect(saysSomething(row('Fire in Dubai'))).toBe(true);
  });

  it('words a radar pass without its units', () => {
    expect(plainEventText('Strait of Hormuz: radar target density 0.00123 (elevated, z=+2.31); 3 radar contact(s) with no AIS')).toBe(
      'Strait of Hormuz from radar satellite: busier than usual. 3 radar echoes had no matching ship signal',
    );
    expect(plainEventText('Suez Canal: radar target density 0.001 (no baseline yet)')).toBe('Suez Canal from radar satellite: nothing earlier to compare it with yet');
    expect(plainEventText('Sentinel-1 SAR over Suez on 2026-12-24: 12 target pixels of 90000 water pixels. VV sigma0 > 1 linear (0.0 dB). This is a target density, not a vessel count.')).not.toMatch(/sigma0|SAR/);
  });

  it('dates each water when the counts differ', () => {
    const p = (name: string, level: number, counted_to: string) => ({ key: name, name, verdict: 'restricted' as const, headline: '', level, attacks_7d: 0, counted_to });
    const v = { shipsTo: '2026-12-25', places: [p('Hormuz', 0.04, '2026-12-25'), p('Suez', 0.58, '2026-12-20')] } as unknown as SituationView;
    expect(trafficLine(v)).toBe('Ship traffic against normal: Hormuz 4% (counted to 25 December), Suez 58% (counted to 20 December).');
  });

  it('puts a name on the side of its dot that is clear of marks', () => {
    const dot = [{ x: 200, y: 100, name: 'Fujairah' }];
    expect(labelSides(dot, 400, 1)).toEqual(['start']);
    expect(labelSides(dot, 400, 1, [{ x: 220, y: 102 }])).toEqual(['end']);
    expect(labelSides(dot, 400, 1, [{ x: 220, y: 102 }, { x: 180, y: 100 }])).toEqual(['start']);
  });

  it('never gives the rest of the result without its range, and calls a range over zero possible luck', () => {
    const ok: MarketPart = { status: 'ok', moves: 17, first_day: '2026-12-02', last_day: '2026-12-26', account_pct: 1.24, market_pct: 2, market_part_pct: 1.5, rest_pct: -0.26, rest_low_pct: -2.1, rest_high_pct: 1.6, beyond_luck: false, costs_complete: true };
    expect(marketPartWords(ok)).toBe("The account's result after costs is +1.24%. The market accounts for about +1.50%. The rest is −0.26%, and could be anywhere from −2.10% to +1.60%. That range includes zero, so the rest may be luck.");
    expect(marketPartWords({ ...ok, beyond_luck: true, costs_complete: false })).toMatch(/more than luck usually explains, though it does not prove skill\. Some costs could not be measured/);
    expect(marketPartWords({ status: 'too_few', moves: 12, needed: 15 })).toBe('Too early to split: 12 of 15 days.');
  });
});
