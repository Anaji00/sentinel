import { describe, it, expect } from 'vitest';
import { formWords, missingSources, monthWords, rateChangeWords, stakeWords, moneyWords, oneAwardWords, parsePlace, pctWords, placeText, visibleEntries, type ComingEntry } from '../lib/everyday';

const entry = (title: string, importance: ComingEntry['importance']): ComingEntry => ({
  date: '2026-12-17', kind: 'earnings', title, detail: '', time: null, importance, ticker: null, url: null,
});

describe('morning page helpers', () => {
  it('says when one recipient got most of a county\'s money', () => {
    const o = { recipient: 'Fisher Sand & Gravel Co', amount: 3.8e9, share_pct: 57.9, award_id: 'W9126G26C0001',
      agency: 'Department of Homeland Security', url: null };
    expect(oneAwardWords(o)).toBe('58% went to one recipient, Fisher Sand & Gravel Co (largest award W9126G26C0001, Department of Homeland Security)');
    expect(oneAwardWords({ ...o, award_id: null })).toBe('58% went to one recipient, Fisher Sand & Gravel Co');
  });

  it('reads a saved place and refuses anything else', () => {
    expect(parsePlace('tx:48453')).toEqual({ state: 'TX', county: '48453' });
    expect(parsePlace('TX:x')).toEqual({ state: 'TX', county: null });
    expect(parsePlace('TX')).toEqual({ state: 'TX', county: null });
    expect(parsePlace('ZZ')).toBeNull();
    expect(parsePlace('{"state":"TX"}')).toBeNull();
    expect(parsePlace(placeText({ state: 'WA', county: '53033' }))).toEqual({ state: 'WA', county: '53033' });
    expect(parsePlace(null)).toBeNull();
  });

  it('writes money and change in words', () => {
    expect(moneyWords(2.19e10)).toBe('$22 billion');
    expect(moneyWords(1.2e9)).toBe('$1.2 billion');
    expect(moneyWords(42_500_000)).toBe('$43 million');
    expect(moneyWords(16952.65)).toBe('$16,953');
    expect(moneyWords(null)).toBe('not stated');
    expect(pctWords(12.34)).toBe('up 12.3% on the year before');
    expect(pctWords(-4)).toBe('down 4.0% on the year before');
    expect(pctWords(0.01)).toBe('about the same as the year before');
    expect(pctWords(null)).toBeNull();
  });

  it('keeps every important entry and fills the rest in order', () => {
    const entries = [entry('a', 'normal'), entry('b', 'high'), entry('c', 'normal'), entry('d', 'high'), entry('e', 'low')];
    const { shown, hidden } = visibleEntries(entries, 3);
    expect(shown.map((e) => e.title)).toEqual(['a', 'b', 'd']);
    expect(hidden).toBe(2);
    expect(visibleEntries(entries, 1).shown.map((e) => e.title)).toEqual(['b', 'd']);
  });

  it('writes months, rate changes and stakes in words', () => {
    expect(monthWords('2026-10')).toBe('October 2026');
    expect(monthWords('2026-13')).toBe('the latest month');
    expect(monthWords(null)).toBe('the latest month');
    expect(rateChangeWords(0.4)).toBe('up 0.4 points on a year earlier');
    expect(rateChangeWords(-1.25)).toBe('down 1.3 points on a year earlier');
    expect(rateChangeWords(0.01)).toBe('unchanged on a year earlier');
    expect(rateChangeWords(null)).toBeNull();
    expect(stakeWords({ pct: 28.93, prior_pct: 26.69 })).toBe('28.93% of the class (was 26.69%)');
    expect(stakeWords({ pct: 5.4, prior_pct: null })).toBe('5.40% of the class');
    expect(stakeWords({ pct: null, prior_pct: null })).toBe('stake not stated');
    expect(formWords({ activist: true, amendment: true })).toBe('activist (13D), update');
    expect(formWords({ activist: false, amendment: false })).toBe('passive (13G)');
  });

  it('names missing sources in words', () => {
    expect(missingSources({ earnings: 'ok', fomc: 'missing', auctions: 'missing' })).toBe('the Fed calendar, Treasury auctions');
    expect(missingSources({ earnings: 'ok' })).toBe('');
    expect(missingSources(undefined)).toBe('');
    // Not collected yet is told apart from could not be read.
    const s = { releases: 'not_collected', fomc: 'missing', detail: 'unavailable', earnings: 'ok' };
    expect(missingSources(s)).toBe('the Fed calendar, agencies and awards');
    expect(missingSources(s, ['not_collected'])).toBe('BEA release dates');
  });
});

describe('companies near you (17 Dec 2026)', () => {
  it('words the next report date and hour', async () => {
    const { reportWords } = await import('../lib/everyday');
    expect(reportWords({ date: '2027-01-28', hour: 'amc' })).toBe('Reports 28 Jan (after the close)');
    expect(reportWords({ date: '2027-01-28', hour: null })).toBe('Reports 28 Jan');
    expect(reportWords(null)).toBeNull();
  });
});
